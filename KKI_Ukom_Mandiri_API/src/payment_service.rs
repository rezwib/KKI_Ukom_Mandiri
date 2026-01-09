use crate::db::DbPool;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;

/// Jenis sumber tagihan di sistem KKI.
/// KOLEKTIF: berasal dari batch_uploads (banyak peserta, satu billing number).
/// MANDIRI: berasal dari pendaftaran_mandiri (satu peserta, satu billing number).
/// CERTIFICATE: berasal dari certificate_payments (satu peserta, satu sertifikat).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SourceType {
    Kolektif,
    Mandiri,
    Certificate,
}

impl SourceType {
    pub fn as_db_str(&self) -> &'static str {
        match self {
            SourceType::Kolektif => "KOLEKTIF",
            SourceType::Mandiri => "MANDIRI",
            SourceType::Certificate => "CERTIFICATE",
        }
    }
}

#[derive(Debug)]
pub enum ServiceError {
    NotFound(String),
    Conflict(String),
    Validation(String),
    Db(sqlx::Error),
}

impl From<sqlx::Error> for ServiceError {
    fn from(err: sqlx::Error) -> Self {
        ServiceError::Db(err)
    }
}

#[derive(Debug, Clone)]
pub struct BillInfo {
    pub source_type: SourceType,
    pub bill_id: i32,
    /// Billing/invoice number as stored in DB (mapped to va_number column).
    pub va_number: String,
    pub amount: i64,
    pub customer_name: String,
    pub exam_name: Option<String>,
    
    // Fields for exam payments
    pub peserta_id: Option<i32>,
    pub jadwal_id: Option<i32>,
    
    // Fields for certificate payments
    pub hasil_ujian_id: Option<i32>,
    pub kolegium_id: Option<i32>,
}

/// Cari billing/invoice number di sistem KKI.
/// Secara fisik masih memakai kolom `va_number` pada tabel eksisting.
pub async fn find_bill_by_billing_number(
    pool: &DbPool,
    billing_number: &str,
) -> Result<BillInfo, ServiceError> {
    // Mandiri (individu) terlebih dahulu
    if let Some(row) = sqlx::query(
        r#"
        SELECT
            pm.id      AS bill_id,
            pm.va_number,
            pm.biaya::bigint AS amount,
            COALESCE(p.nama, 'Peserta Mandiri') AS customer_name,
            j.nama_ujian AS exam_name,
            pm.peserta_id,
            pm.jadwal_id
        FROM pendaftaran_mandiri pm
        JOIN peserta p ON p.id = pm.peserta_id
        JOIN jadwal_ujian j ON j.id = pm.jadwal_id
        WHERE pm.va_number = $1
        "#,
    )
    .bind(billing_number)
    .fetch_optional(pool)
    .await?
    {
        let bill = BillInfo {
            source_type: SourceType::Mandiri,
            bill_id: row.get("bill_id"),
            va_number: row.get("va_number"),
            amount: row.get("amount"),
            customer_name: row.get("customer_name"),
            exam_name: row.try_get("exam_name").ok(),
            peserta_id: row.try_get("peserta_id").ok(),
            jadwal_id: row.try_get("jadwal_id").ok(),
            hasil_ujian_id: None,
            kolegium_id: None,
        };
        return Ok(bill);
    }

    // Kolektif
    if let Some(row) = sqlx::query(
        r#"
        SELECT
            ba.id      AS bill_id,
            ba.va_number,
            ba.total_amount::bigint AS amount,
            ppt.nama_pic AS customer_name,
            j.nama_ujian AS exam_name,
            ba.jadwal_id
        FROM batch_uploads ba
        JOIN prodi_pt ppt ON ppt.id = ba.prodi_pt_id
        JOIN peserta p2 ON p2.batch_upload_id = ba.id
        JOIN jadwal_ujian j ON j.id = p2.jadwal_id
        WHERE ba.va_number = $1
        LIMIT 1
        "#,
    )
    .bind(billing_number)
    .fetch_optional(pool)
    .await?
    {
        let bill = BillInfo {
            source_type: SourceType::Kolektif,
            bill_id: row.get("bill_id"),
            va_number: row.get("va_number"),
            amount: row.get("amount"),
            customer_name: row.get("customer_name"),
            exam_name: row.try_get("exam_name").ok(),
            peserta_id: None,
            jadwal_id: row.try_get("jadwal_id").ok(),
            hasil_ujian_id: None,
            kolegium_id: None,
        };
        return Ok(bill);
    }

    // Certificate
    if let Some(row) = sqlx::query(
        r#"
        SELECT
            cp.id      AS bill_id,
            cp.va_number,
            cp.biaya::bigint AS amount,
            p.nama AS customer_name,
            cp.peserta_id,
            cp.hasil_ujian_id,
            cp.kolegium_id
        FROM certificate_payments cp
        JOIN peserta p ON p.id = cp.peserta_id
        WHERE cp.va_number = $1
        "#,
    )
    .bind(billing_number)
    .fetch_optional(pool)
    .await?
    {
        let bill = BillInfo {
            source_type: SourceType::Certificate,
            bill_id: row.get("bill_id"),
            va_number: row.get("va_number"),
            amount: row.get("amount"),
            customer_name: row.get("customer_name"),
            exam_name: None,
            peserta_id: row.try_get("peserta_id").ok(),
            jadwal_id: None,
            hasil_ujian_id: row.try_get("hasil_ujian_id").ok(),
            kolegium_id: row.try_get("kolegium_id").ok(),
        };
        return Ok(bill);
    }

    Err(ServiceError::NotFound(
        "VA tidak ditemukan di sistem".to_string(),
    ))
}

pub async fn upsert_transaction_for_inquiry(
    pool: &DbPool,
    bill: &BillInfo,
    client_ref_no: &str,
    bank_amount: Option<i64>,
) -> Result<i64, ServiceError> {
    // Check if amount matches if provided
    if let Some(bank_amount) = bank_amount {
        if bank_amount != bill.amount {
            return Err(ServiceError::Validation(format!(
                "Invalid amount"
            )));
        }
    }

    // Check if this VA has already been paid
    let existing_paid = sqlx::query(
        r#"
        SELECT id, status
        FROM mandiri_payment_transactions
        WHERE va_number = $1 AND status = 'PAID'
        LIMIT 1
        "#,
    )
    .bind(&bill.va_number)
    .fetch_optional(pool)
    .await?;

    if existing_paid.is_some() {
        return Err(ServiceError::Validation("Paid bill".to_string()));
    }

    // Check for existing inquiry with this client_ref_no
    if let Some(row) = sqlx::query(
        r#"
        SELECT id, status
        FROM mandiri_payment_transactions
        WHERE client_ref_no = $1
        "#,
    )
    .bind(client_ref_no)
    .fetch_optional(pool)
    .await?
    {
        let id: i64 = row.get("id");
        let status: String = row.get("status");
        
        // If already paid, return error
        if status == "PAID" {
            return Err(ServiceError::Validation("Paid bill".to_string()));
        }
        
        // Update existing inquiry
        sqlx::query(
            r#"
            UPDATE mandiri_payment_transactions
               SET latest_inquiry_at = NOW(),
                   updated_at = NOW()
             WHERE id = $1
            "#,
        )
        .bind(id)
        .execute(pool)
        .await?;
        return Ok(id);
    }

    let (fk_column, _fk_value) = match bill.source_type {
        SourceType::Mandiri => ("pendaftaran_mandiri_id", bill.bill_id),
        SourceType::Kolektif => ("batch_upload_id", bill.bill_id),
        SourceType::Certificate => ("certificate_payment_id", bill.bill_id),
    };

    let query = format!(
        r#"
        INSERT INTO mandiri_payment_transactions
            (va_number, source_type, {fk_column},
             client_ref_no, amount, currency,
             status, latest_inquiry_at, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, 'IDR',
                'INQUIRY_OK', NOW(), NOW(), NOW())
        RETURNING id
        "#
    );

    let row = sqlx::query(&query)
        .bind(&bill.va_number)
        .bind(bill.source_type.as_db_str())
        .bind(bill.bill_id)
        .bind(client_ref_no)
        .bind(bill.amount)
        .fetch_one(pool)
        .await?;

    Ok(row.get::<i64, _>("id"))
}

pub async fn log_event(
    pool: &DbPool,
    tx_id: i64,
    event_type: &str,
    request_body: Option<serde_json::Value>,
    response_body: Option<serde_json::Value>,
    bank_endpoint: Option<&str>,
    http_method: Option<&str>,
    http_status_code: Option<i32>,
    result_code: Option<&str>,
    result_message: Option<&str>,
) -> Result<(), ServiceError> {
    sqlx::query(
        r#"
        INSERT INTO mandiri_payment_logs (
            mandiri_payment_transaction_id,
            event_type,
            http_method,
            http_status,
            bank_endpoint,
            request_time,
            response_time,
            request_body,
            response_body,
            result_code,
            result_message
        )
        VALUES ($1, $2, $3, $4, $5, NOW(), NOW(), $6, $7, $8, $9)
        "#,
    )
    .bind(tx_id)
    .bind(event_type)
    .bind(http_method)
    .bind(http_status_code)
    .bind(bank_endpoint)
    .bind(request_body)
    .bind(response_body)
    .bind(result_code)
    .bind(result_message)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn process_payment_callback(
    pool: &DbPool,
    bank_ref_no: &str,
    client_ref_no: &str,
    billing_number: &str,
    paid_amount: i64,
    payment_datetime: DateTime<Utc>,
    status_code: &str,
    raw_payload: serde_json::Value,
) -> Result<i64, ServiceError> {
    let mut tx = pool.begin().await?;

    let idempotency_row = sqlx::query(
        r#"
        INSERT INTO mandiri_callback_idempotency (
            bank_ref_no, callback_type,
            received_at, processed
        )
        VALUES ($1, 'PAYMENT_CALLBACK', NOW(), FALSE)
        ON CONFLICT (bank_ref_no, callback_type) DO NOTHING
        RETURNING id
        "#,
    )
    .bind(bank_ref_no)
    .fetch_optional(&mut *tx)
    .await?;

    if idempotency_row.is_none() {
        let existing = sqlx::query(
            r#"
            SELECT mpt.id
              FROM mandiri_payment_transactions mpt
              JOIN mandiri_callback_idempotency mci
                ON mci.mandiri_payment_transaction_id = mpt.id
             WHERE mci.bank_ref_no = $1
               AND mci.callback_type = 'PAYMENT_CALLBACK'
            "#,
        )
        .bind(bank_ref_no)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = existing {
            let tx_id: i64 = row.get("id");
            tx.commit().await?;
            return Ok(tx_id);
        }

        return Err(ServiceError::Conflict(
            "Duplicate callback without existing transaction link".to_string(),
        ));
    }

    let tx_row = sqlx::query(
        r#"
        SELECT
            id,
            va_number,
            amount::bigint AS amount,
            source_type,
            batch_upload_id,
            pendaftaran_mandiri_id
          FROM mandiri_payment_transactions
         WHERE client_ref_no = $1
        FOR UPDATE
        "#,
    )
    .bind(client_ref_no)
    .fetch_optional(&mut *tx)
    .await?;

    let tx_row = if let Some(row) = tx_row {
        row
    } else {
        sqlx::query(
            r#"
            SELECT
                id,
                va_number,
                amount::bigint AS amount,
                source_type,
                batch_upload_id,
                pendaftaran_mandiri_id
              FROM mandiri_payment_transactions
             WHERE va_number = $1
               AND amount = $2
            FOR UPDATE
            "#,
        )
        .bind(billing_number)
        .bind(paid_amount)
        .fetch_one(&mut *tx)
        .await?
    };

    let tx_id: i64 = tx_row.get("id");
    let current_amount: i64 = tx_row.get::<i64, _>("amount");

    if current_amount != paid_amount {
        return Err(ServiceError::Validation(
            "Nominal bayar tidak sesuai dengan tagihan".to_string(),
        ));
    }

    let new_status = if status_code == "00" {
        "PAID"
    } else {
        "FAILED"
    };

    sqlx::query(
        r#"
        UPDATE mandiri_payment_transactions
           SET status = $1,
               bank_ref_no = COALESCE(bank_ref_no, $2),
               paid_at = CASE WHEN $1 = 'PAID' THEN $3 ELSE paid_at END,
               updated_at = NOW()
         WHERE id = $4
        "#,
    )
    .bind(new_status)
    .bind(bank_ref_no)
    .bind(payment_datetime)
    .bind(tx_id)
    .execute(&mut *tx)
    .await?;

    let source_type: String = tx_row.get("source_type");
    if source_type == "MANDIRI" {
        let bill_id: i32 = tx_row.get("pendaftaran_mandiri_id");
        sqlx::query(
            r#"
            UPDATE pendaftaran_mandiri
               SET payment_status = $1,
                   payment_date = CASE WHEN $1 = 'PAID' THEN $2 ELSE payment_date END
             WHERE id = $3
            "#,
        )
        .bind(new_status)
        .bind(payment_datetime)
        .bind(bill_id)
        .execute(&mut *tx)
        .await?;

        // If payment is successful, create ujian_peserta record to register the participant
        if new_status == "PAID" {
            // Get peserta_id and jadwal_id from pendaftaran_mandiri
            let pendaftaran_row = sqlx::query(
                r#"
                SELECT peserta_id, jadwal_id
                FROM pendaftaran_mandiri
                WHERE id = $1
                "#,
            )
            .bind(bill_id)
            .fetch_one(&mut *tx)
            .await?;

            let peserta_id: i32 = pendaftaran_row.get("peserta_id");
            let jadwal_id: i32 = pendaftaran_row.get("jadwal_id");

            // Create ujian_peserta for this peserta & jadwal if not already registered
            sqlx::query(
                r#"
                INSERT INTO ujian_peserta (
                    peserta_id,
                    jadwal_id,
                    status_pembayaran,
                    tanggal_daftar,
                    tanggal_bayar
                )
                SELECT $1, $2, 'lunas', $3, $3
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM ujian_peserta
                    WHERE peserta_id = $1 AND jadwal_id = $2
                )
                "#,
            )
            .bind(peserta_id)
            .bind(jadwal_id)
            .bind(payment_datetime)
            .execute(&mut *tx)
            .await?;
        }
    } else if source_type == "KOLEKTIF" {
        let bill_id: i32 = tx_row.get("batch_upload_id");
        sqlx::query(
            r#"
            UPDATE batch_uploads
               SET payment_status = $1,
                   payment_date = CASE WHEN $1 = 'PAID' THEN $2 ELSE payment_date END
             WHERE id = $3
            "#,
        )
        .bind(new_status)
        .bind(payment_datetime)
        .bind(bill_id)
        .execute(&mut *tx)
        .await?;

        // For KOLEKTIF, mirror the behavior of confirm_batch_payment in the Python backend:
        // when payment is successful, register all peserta in the batch to the assigned jadwal.
        if new_status == "PAID" {
            sqlx::query(
                r#"
                INSERT INTO ujian_peserta (
                    peserta_id,
                    jadwal_id,
                    status_pembayaran,
                    tanggal_daftar,
                    tanggal_bayar
                )
                SELECT
                    p.id AS peserta_id,
                    b.jadwal_id,
                    'lunas' AS status_pembayaran,
                    $2      AS tanggal_daftar,
                    $2      AS tanggal_bayar
                FROM peserta p
                JOIN batch_uploads b
                  ON b.id = p.batch_upload_id
                LEFT JOIN ujian_peserta up
                  ON up.peserta_id = p.id
                 AND up.jadwal_id = b.jadwal_id
                WHERE b.id = $1
                  AND b.jadwal_id IS NOT NULL
                  AND up.id IS NULL
                "#,
            )
            .bind(bill_id)
            .bind(payment_datetime)
            .execute(&mut *tx)
            .await?;
        }
    } else if source_type == "CERTIFICATE" {
        let bill_id: i32 = tx_row.get("certificate_payment_id");
        sqlx::query(
            r#"
            UPDATE certificate_payments
               SET payment_status = $1,
                   payment_date = CASE WHEN $1 = 'PAID' THEN $2 ELSE payment_date END
             WHERE id = $3
            "#,
        )
        .bind(new_status)
        .bind(payment_datetime)
        .bind(bill_id)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        r#"
        UPDATE mandiri_callback_idempotency
           SET mandiri_payment_transaction_id = $1,
               processed = TRUE,
               processed_at = NOW()
         WHERE bank_ref_no = $2
           AND callback_type = 'PAYMENT_CALLBACK'
        "#,
    )
    .bind(tx_id)
    .bind(bank_ref_no)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO mandiri_payment_logs (
            mandiri_payment_transaction_id,
            event_type,
            http_method,
            http_status,
            bank_endpoint,
            request_time,
            response_time,
            request_body,
            response_body,
            result_code,
            result_message
        )
        VALUES ($1, 'PAYMENT_CALLBACK', 'POST', 200, '/api/v1/payments/confirm',
                NOW(), NOW(), $2, NULL, $3, 'Payment callback processed')
        "#,
    )
    .bind(tx_id)
    .bind(raw_payload)
    .bind(status_code)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(tx_id)
}

pub async fn get_transaction_status_by_client_ref(
    pool: &DbPool,
    client_ref_no: &str,
) -> Result<(String, String, Option<DateTime<Utc>>, String), ServiceError> {
    let row = sqlx::query(
        r#"
        SELECT va_number, status, paid_at
          FROM mandiri_payment_transactions
         WHERE client_ref_no = $1
        "#,
    )
    .bind(client_ref_no)
    .fetch_optional(pool)
    .await?;

    let row = match row {
        Some(r) => r,
        None => {
            return Err(ServiceError::NotFound(
                "Transaksi tidak ditemukan untuk client_ref_no ini".to_string(),
            ))
        }
    };

    let va_number: String = row.get("va_number");
    let status: String = row.get("status");
    let paid_at: Option<DateTime<Utc>> = row.try_get("paid_at").ok();

    let status_map = [
        ("PENDING", "01"),
        ("INQUIRY_OK", "01"),
        ("PAID", "00"),
        ("FAILED", "09"),
        ("EXPIRED", "68"),
        ("CANCELLED", "17"),
    ];
    let code = status_map
        .iter()
        .find(|(s, _)| *s == status.as_str())
        .map(|(_, c)| *c)
        .unwrap_or("09")
        .to_string();

    Ok((va_number, status, paid_at, code))
}


