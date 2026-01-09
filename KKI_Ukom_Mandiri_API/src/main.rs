mod db;
mod payment_service;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use db::DbPool;
use payment_service::{
    find_bill_by_billing_number, get_transaction_status_by_client_ref, process_payment_callback,
    upsert_transaction_for_inquiry, ServiceError,
};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::env;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::sleep;
use tower_http::timeout::TimeoutLayer;
use tracing::{error, info, Level};
use tracing_subscriber::FmtSubscriber;
use utoipa::{OpenApi, ToSchema};
use utoipa_swagger_ui::SwaggerUi;
use dotenvy::dotenv;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
enum AppMode {
    Api,
    Worker,
}

#[derive(Clone)]
struct AppConfig {
    service_name: String,
    database_url: String,
    redis_url: String,
    queue_key: String,
    queue_pop_timeout_secs: usize,
    worker_concurrency: usize,
    http_port: u16,
    mode: AppMode,
}

#[derive(Clone)]
struct AppState {
    service_name: String,
    db_pool: DbPool,
    queue: RedisQueue,
}

#[derive(Serialize, ToSchema)]
struct HealthResponse {
    status: String,
    service: String,
}

#[derive(Serialize, ToSchema)]
struct ErrorResponse {
    message: String,
}

/// Mandiri-compliant error response with response code and message
#[derive(Serialize, ToSchema)]
struct MandiriErrorResponse {
    /// 7-digit response code as per Mandiri specification
    #[serde(rename = "responseCode")]
    #[schema(example = "4042401")]
    response_code: String,
    /// Human-readable response message
    #[serde(rename = "responseMessage")]
    #[schema(example = "Invalid Bill/Virtual Account not found")]
    response_message: String,
}

/// API context to determine which response codes to use
#[derive(Clone, Copy)]
enum ApiContext {
    Inquiry,
    Payment,
    Status,
}

/// Response code definitions for Mandiri VA API
struct ResponseCodes;

impl ResponseCodes {
    // ========== INQUIRY API (24XX series) ==========
    // Success
    const INQUIRY_SUCCESS: &'static str = "2002400";
    
    // Bad Request (400)
    const INQUIRY_BAD_REQUEST: &'static str = "4002400";
    const INQUIRY_INVALID_FIELD_FORMAT: &'static str = "4002401";
    const INQUIRY_INVALID_MANDATORY_FIELD: &'static str = "4002402";
    
    // Unauthorized (401)
    const INQUIRY_UNAUTHORIZED: &'static str = "4012400";
    const INQUIRY_INVALID_TOKEN: &'static str = "4012401";
    
    // Not Found (404)
    const INQUIRY_VA_NOT_FOUND: &'static str = "4042401";
    const INQUIRY_VA_BLOCKED: &'static str = "4042412";
    const INQUIRY_VA_EXPIRED: &'static str = "4042519";
    const INQUIRY_INVALID_AMOUNT: &'static str = "4042413";
    const INQUIRY_PAID_BILL: &'static str = "4042414";
    
    // Conflict (409)
    const INQUIRY_CONFLICT_DUPLICATE_EXTERNAL_ID: &'static str = "4092400";
    
    // Too Many Requests (429)
    const INQUIRY_TOO_MANY_REQUESTS: &'static str = "4292400";
    
    // Internal Server Error (500)
    const INQUIRY_GENERAL_ERROR: &'static str = "5002400";
    const INQUIRY_INTERNAL_SERVER_ERROR: &'static str = "5002401";
    
    // Gateway Timeout (504)
    const INQUIRY_TIMEOUT: &'static str = "5042400";
    
    // ========== PAYMENT CONFIRMATION API (25XX series) ==========
    // Success
    const PAYMENT_SUCCESS: &'static str = "2002500";

    // ========== STATUS API (26XX series) ==========
    // Success
    const STATUS_SUCCESS: &'static str = "2002600";

    // Bad Request (400)
    const STATUS_INVALID_FIELD_FORMAT: &'static str = "4002601";
    const STATUS_INVALID_MANDATORY_FIELD: &'static str = "4002602";

    // Unauthorized (401)
    const STATUS_UNAUTHORIZED: &'static str = "4012600";
    const STATUS_INVALID_TOKEN: &'static str = "4012601";

    // Forbidden (403)
    const STATUS_FEATURE_NOT_ALLOWED: &'static str = "4032606";

    // Not Found (404)
    const STATUS_TRANSACTION_NOT_FOUND: &'static str = "4042601";

    // Conflict (409)
    const STATUS_CONFLICT_DUPLICATE_EXTERNAL_ID: &'static str = "4092600";

    // Too Many Requests (429)
    const STATUS_TOO_MANY_REQUESTS: &'static str = "4292600";

    // Internal Server Error (500)
    const STATUS_GENERAL_ERROR: &'static str = "5002600";

    // Gateway Timeout (504)
    const STATUS_TIMEOUT: &'static str = "5042600";
    
    // Bad Request (400)
    const PAYMENT_BAD_REQUEST: &'static str = "4002500";
    const PAYMENT_INVALID_FIELD_FORMAT: &'static str = "4002501";
    const PAYMENT_INVALID_MANDATORY_FIELD: &'static str = "4002502";
    
    // Unauthorized (401)
    const PAYMENT_UNAUTHORIZED: &'static str = "4012500";
    const PAYMENT_INVALID_TOKEN: &'static str = "4012501";
    
    // Not Found (404)
    const PAYMENT_VA_BLOCKED: &'static str = "4042512";
    const PAYMENT_VA_EXPIRED: &'static str = "4042519";
    const PAYMENT_INVALID_AMOUNT: &'static str = "4042513";
    const PAYMENT_PAID_BILL: &'static str = "4042514";
    
    // Conflict (409)
    const PAYMENT_CONFLICT_DUPLICATE_EXTERNAL_ID: &'static str = "4092500";
    
    // Too Many Requests (429)
    const PAYMENT_TOO_MANY_REQUESTS: &'static str = "4292500";
    
    // Internal Server Error (500)
    const PAYMENT_GENERAL_ERROR: &'static str = "5002500";
    const PAYMENT_INTERNAL_SERVER_ERROR: &'static str = "5002501";
    
    // Gateway Timeout (504)
    const PAYMENT_TIMEOUT: &'static str = "5042500";
}

#[derive(Debug)]
enum QueueError {
    Redis(redis::RedisError),
    Json(serde_json::Error),
}

impl From<redis::RedisError> for QueueError {
    fn from(err: redis::RedisError) -> Self {
        QueueError::Redis(err)
    }
}

impl From<serde_json::Error> for QueueError {
    fn from(err: serde_json::Error) -> Self {
        QueueError::Json(err)
    }
}

#[derive(Clone)]
struct RedisQueue {
    client: redis::Client,
    queue_key: String,
    pop_timeout_secs: usize,
}

impl RedisQueue {
    async fn new(redis_url: &str, queue_key: &str, pop_timeout_secs: usize) -> Result<Self, redis::RedisError> {
        let client = redis::Client::open(redis_url)?;
        Ok(Self {
            client,
            queue_key: queue_key.to_string(),
            pop_timeout_secs,
        })
    }

    async fn enqueue_payment(&self, job: &PaymentJob) -> Result<(), QueueError> {
        let payload = serde_json::to_string(job)?;
        let mut conn = self.client.get_async_connection().await?;
        let _: () = conn.lpush(&self.queue_key, payload).await?;
        Ok(())
    }

    async fn blocking_pop(&self) -> Result<Option<PaymentJob>, QueueError> {
        let mut conn = self.client.get_async_connection().await?;
        let result: Option<(String, String)> = conn
            .brpop(&self.queue_key, self.pop_timeout_secs as f64)
            .await?;

        if let Some((_, payload)) = result {
            let job = serde_json::from_str(&payload)?;
            Ok(Some(job))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct PaymentJob {
    job_id: String,
    reference_no: String,
    payment_request_id: String,
    virtual_account_no: String,
    paid_amount_minor: i64,
    payment_datetime: DateTime<Utc>,
    status_code: String,
    raw_payload: serde_json::Value,
}

impl AppConfig {
    fn from_env() -> Self {
        let service_name = env::var("SERVICE_NAME").unwrap_or_else(|_| "exam-payment-mandiri".to_string());
        let database_url =
            env::var("DATABASE_URL").expect("DATABASE_URL must be set to connect to PostgreSQL");
        let redis_url = env::var("REDIS_URL").expect("REDIS_URL must be set to connect to Redis");
        let queue_key = env::var("QUEUE_KEY").unwrap_or_else(|_| "mandiri:payments".to_string());
        let queue_pop_timeout_secs = env::var("QUEUE_POP_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(5);
        let worker_concurrency = env::var("WORKER_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(2);
        let http_port = env::var("APP_PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(3000);
        let mode = match env::var("APP_MODE")
            .unwrap_or_else(|_| "api".to_string())
            .to_lowercase()
            .as_str()
        {
            "worker" => AppMode::Worker,
            _ => AppMode::Api,
        };

        Self {
            service_name,
            database_url,
            redis_url,
            queue_key,
            queue_pop_timeout_secs,
            worker_concurrency,
            http_port,
            mode,
        }
    }
}

#[derive(Deserialize, ToSchema)]
struct InquiryAmount {
    /// Monetary value with 2 decimal places as mandated by Mandiri.
    /// Example: "1000000.00"
    #[schema(example = "1000000.00")]
    value: String,
    /// Currency code, e.g., "IDR".
    #[schema(example = "IDR")]
    currency: String,
}

/// Inquiry request payload as sent by Mandiri / ASPI for VA inquiry.
#[derive(Deserialize, ToSchema)]
struct InquiryRequest {
    /// 5-digit company code + 3 spaces left-padded (e.g. "   12345").
    #[serde(rename = "partnerServiceId")]
    #[schema(example = "   12345")]
    partner_service_id: String,

    /// Customer identifier used by Mandiri.
    #[serde(rename = "customerNo")]
    #[schema(example = "00000000000000000001")]
    customer_no: String,

    /// Full virtual account number = partnerServiceId + customerNo.
    /// This is mapped to our internal VA/billing number.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = "   1234500000000000000001")]
    virtual_account_no: String,

    /// Transaction timestamp from Mandiri.
    #[serde(rename = "trxDateInit")]
    #[schema(example = "2025-01-01T12:34:56+07:00")]
    trx_date_init: String,

    /// Mandiri channel code (numeric, 4 digits).
    #[serde(rename = "channelCode")]
    #[schema(example = 1000)]
    channel_code: i32,

    /// Optional hashed payer account number.
    #[serde(rename = "hashedSourceAccountNo")]
    hashed_source_account_no: Option<String>,

    /// Language, must be "id" or "en".
    #[serde(rename = "language")]
    #[schema(example = "id")]
    language: String,

    /// Optional amount object; if present, must match bill amount in the system.
    #[serde(rename = "amount")]
    amount: Option<InquiryAmount>,

    /// Unique inquiry identifier from Mandiri.
    /// This is mapped to our internal client_ref_no.
    #[serde(rename = "inquiryRequestId")]
    #[schema(example = "0101123456000000000012")]
    inquiry_request_id: String,
}

#[derive(Serialize, ToSchema)]
struct InquiryResponse {
    status_code: String,
    status_message: String,
    client_ref_no: String,
    /// Billing or invoice number echoed back to the bank.
    billing_number: String,
    amount: i64,
    customer_name: String,
    bill_type: String,
    exam_name: Option<String>,
}

#[derive(Deserialize, Serialize, ToSchema)]
struct PaymentAmount {
    /// Monetary value with 2 decimal places (e.g. "10000.00").
    #[schema(example = "10000.00")]
    value: String,
    /// Currency code, e.g., "IDR".
    #[schema(example = "IDR")]
    currency: String,
}

/// Reason object for inquiry status (multi-language).
#[derive(Serialize, ToSchema)]
struct InquiryReason {
    #[schema(example = "Inquiry success")]
    english: String,
    #[schema(example = "Inquiry berhasil")]
    indonesia: String,
}

/// Bill amount for inquiry bill details.
#[derive(Serialize, ToSchema)]
struct InquiryBillAmount {
    /// Monetary value with 2 decimal places (e.g. "10000.00").
    #[schema(example = "10000.00")]
    value: String,
    /// Currency code, e.g., "IDR".
    #[schema(example = "IDR")]
    currency: String,
}

/// Single bill detail entry for inquiry response.
#[derive(Serialize, ToSchema)]
struct InquiryBillDetail {
    /// Bill code (e.g., "01", "02").
    #[serde(rename = "billCode")]
    #[schema(example = "01")]
    bill_code: String,
    /// Bill name.
    #[serde(rename = "billName")]
    #[schema(example = "Uji Kompetensi")]
    bill_name: String,
    /// Nominal with 2 decimals.
    #[serde(rename = "billAmount")]
    bill_amount: InquiryBillAmount,
}

/// Virtual account data block for Mandiri inquiry response.
#[derive(Serialize, ToSchema)]
struct InquiryVirtualAccountData {
    /// Status of inquiry (00: Success).
    #[serde(rename = "inquiryStatus")]
    #[schema(example = "00")]
    inquiry_status: Option<String>,
    /// Reason for inquiry status.
    #[serde(rename = "inquiryReason")]
    inquiry_reason: Option<InquiryReason>,
    /// 5-digit company code + 3 spaces left-padded.
    #[serde(rename = "partnerServiceId")]
    #[schema(example = " 81808")]
    partner_service_id: String,
    /// Customer identifier.
    #[serde(rename = "customerNo")]
    #[schema(example = "81808087811437538")]
    customer_no: String,
    /// Full virtual account number.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = " 81808087811437538")]
    virtual_account_no: String,
    /// Customer name.
    #[serde(rename = "virtualAccountName")]
    #[schema(example = "ABCD 087811437538")]
    virtual_account_name: String,
    /// Customer phone (optional).
    #[serde(rename = "virtualAccountPhone", skip_serializing_if = "Option::is_none")]
    virtual_account_phone: Option<String>,
    /// Total amount due.
    #[serde(rename = "totalAmount")]
    total_amount: Option<InquiryBillAmount>,
    /// Fee amount.
    #[serde(rename = "feeAmount")]
    fee_amount: Option<InquiryBillAmount>,
    /// Sub company (optional).
    #[serde(rename = "subCompany", skip_serializing_if = "Option::is_none")]
    sub_company: Option<String>,
    /// Array of bill details.
    #[serde(rename = "billDetails")]
    bill_details: Vec<InquiryBillDetail>,
    /// Optional free text objects (receipts, etc).
    #[serde(rename = "freeTexts", skip_serializing_if = "Option::is_none")]
    free_texts: Option<Vec<FreeText>>,
}

/// Mandiri-compliant inquiry VA response.
#[derive(Serialize, ToSchema)]
struct InquiryVaResponse {
    /// Response code to Mandiri (2002400 for success).
    #[serde(rename = "responseCode")]
    #[schema(example = "2002400")]
    response_code: String,
    /// Response description.
    #[serde(rename = "responseMessage")]
    #[schema(example = "Successful")]
    response_message: String,
    /// Virtual account data block (contains inquiry details).
    #[serde(rename = "virtualAccountData")]
    virtual_account_data: InquiryVirtualAccountData,
}

/// Payment request payload from Mandiri for VA payment.
#[derive(Deserialize, Serialize, ToSchema)]
struct PaymentConfirmRequest {
    /// 5-digit company code + 3 space padding (left).
    #[serde(rename = "partnerServiceId")]
    #[schema(example = "   12345")]
    partner_service_id: String,

    /// Customer identifier.
    #[serde(rename = "customerNo")]
    #[schema(example = "00000000000000000001")]
    customer_no: String,

    /// Full virtual account number = partnerServiceId + customerNo.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = "   1234500000000000000001")]
    virtual_account_no: String,

    /// Customer name.
    #[serde(rename = "virtualAccountName")]
    #[schema(example = "Nama Peserta Ukom")]
    virtual_account_name: String,

    /// Transaction timestamp from Mandiri.
    #[serde(rename = "trxDateTime")]
    #[schema(example = "2025-01-01T12:34:56+07:00")]
    trx_date_time: String,

    /// Mandiri channel code (numeric, 4 digits).
    #[serde(rename = "channelCode")]
    #[schema(example = 1000)]
    channel_code: i32,

    /// Success transaction reference ID generated by Mandiri.
    #[serde(rename = "referenceNo")]
    #[schema(example = "MANDIRI-REF-ABC123")]
    reference_no: String,

    /// Payer hashed account number.
    #[serde(rename = "hashedSourceAccountNo")]
    #[schema(example = "A1B2C3D4E5F6A1B2C3D4E5F6A1B2C3D4")]
    hashed_source_account_no: String,

    /// Paid amount object; for close payment VA this must match bill amount.
    #[serde(rename = "paidAmount")]
    paid_amount: Option<PaymentAmount>,

    /// Unique identifier from Inquiry; mapped to our internal client_ref_no.
    #[serde(rename = "paymentRequestId")]
    #[schema(example = "0101123456000000000012")]
    payment_request_id: String,

    /// Hex representation of binary bills selection.
    #[serde(rename = "paidBills")]
    #[schema(example = "9000")]
    paid_bills: String,

    /// 'N' -> first attempt, 'Y' -> retry after timeout.
    #[serde(rename = "flagAdvise")]
    #[schema(example = "N")]
    flag_advise: String,
}

#[derive(Serialize, ToSchema)]
struct PaymentFlagReason {
    /// Reason for payment status in English.
    #[schema(example = "Success payment flag")]
    english: String,
    /// Reason for payment status in Bahasa Indonesia (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(example = "Pembayaran berhasil")]
    indonesia: Option<String>,
}

#[derive(Serialize, ToSchema)]
struct PaymentResponseAmount {
    /// Monetary value with 2 decimal places (e.g. "10000.00").
    #[schema(example = "10000.00")]
    value: String,
    /// Currency code, e.g., "IDR".
    #[schema(example = "IDR")]
    currency: String,
}

#[derive(Serialize, ToSchema)]
struct VirtualAccountData {
    /// Payment flag reason.
    #[serde(rename = "paymentFlagReason")]
    payment_flag_reason: PaymentFlagReason,
    /// 5-digit company code + 3 spaces left-padded.
    #[serde(rename = "partnerServiceId")]
    #[schema(example = " 88108")]
    partner_service_id: String,
    /// Customer identifier.
    #[serde(rename = "customerNo")]
    #[schema(example = "88108087811437538")]
    customer_no: String,
    /// Full virtual account number.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = " 88108087811437538")]
    virtual_account_no: String,
    /// Customer name.
    #[serde(rename = "virtualAccountName")]
    #[schema(example = "ABCD 087811437538")]
    virtual_account_name: String,
    /// Customer phone (optional).
    #[serde(rename = "virtualAccountPhone", skip_serializing_if = "Option::is_none")]
    virtual_account_phone: Option<String>,
    /// Payment request ID from inquiry.
    #[serde(rename = "paymentRequestId")]
    #[schema(example = "1027664600255163315933")]
    payment_request_id: String,
    /// Paid amount.
    #[serde(rename = "paidAmount")]
    paid_amount: PaymentResponseAmount,
    /// Transaction timestamp in RFC3339 format.
    #[serde(rename = "trxDateTime")]
    #[schema(example = "2022-02-24T16:35:06+07:00")]
    trx_date_time: Option<String>,
    /// Optional free text objects (receipts, etc).
    #[serde(rename = "freeTexts", skip_serializing_if = "Option::is_none")]
    free_texts: Option<Vec<FreeText>>,
}

#[derive(Serialize, ToSchema)]
struct FreeText {
    #[schema(example = "Thank you for your payment")]
    english: String,
    #[schema(example = "Terima kasih atas pembayaran Anda")]
    indonesia: String,
}

#[derive(Serialize, ToSchema)]
struct PaymentConfirmResponse {
    /// Response code to Mandiri (length 7 as per spec).
    #[serde(rename = "responseCode")]
    #[schema(example = "2002500")]
    response_code: String,
    /// Response description.
    #[serde(rename = "responseMessage")]
    #[schema(example = "Successful")]
    response_message: String,
    /// Virtual account data block (contains payment details and free texts).
    #[serde(rename = "virtualAccountData")]
    virtual_account_data: VirtualAccountData,
}

#[derive(Deserialize, ToSchema)]
struct TransferVAStatusRequest {
    /// 5-digit company code + 3 spaces (e.g. "   12345").
    #[serde(rename = "partnerServiceId")]
    #[schema(example = "   12345")]
    partner_service_id: String,

    /// Customer identifier (20 digits, zero-padded).
    #[serde(rename = "customerNo")]
    #[schema(example = "00000000000000000001")]
    customer_no: String,

    /// Full virtual account number = partnerServiceId + customerNo.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = "   1234500000000000000001")]
    virtual_account_no: String,

    /// Unique inquiry identifier from inquiry request.
    #[serde(rename = "inquiryRequestId")]
    #[schema(example = "0101123456000000000012")]
    inquiry_request_id: String,
}

#[derive(Serialize, ToSchema)]
struct AdditionalInfo {
    /// Payer hashed account number.
    #[serde(rename = "hashedSourceAccountNo")]
    #[schema(example = "A1B2C3D4E5F6A1B2C3D4E5F6A1B2C3D4")]
    hashed_source_account_no: String,

    /// Bank transaction channel code.
    #[serde(rename = "channelCode")]
    #[schema(example = 1000)]
    channel_code: i32,
}

#[derive(Serialize, ToSchema)]
struct TransferVAStatusResponse {
    /// Response code - "2002600" for Success.
    #[serde(rename = "responseCode")]
    #[schema(example = "2002600")]
    response_code: String,

    /// Response description.
    #[serde(rename = "responseMessage")]
    #[schema(example = "Successful")]
    response_message: String,

    /// Virtual account data object (contains payment details and metadata).
    #[serde(rename = "virtualAccountData")]
    virtual_account_data: TransferVAStatusVirtualAccountData,
}

#[derive(Serialize, ToSchema)]
struct TransferVAStatusVirtualAccountData {
    /// 5-digit company code + 3 spaces left-padded.
    #[serde(rename = "partnerServiceId")]
    #[schema(example = "   81808")]
    partner_service_id: String,

    /// Customer identifier.
    #[serde(rename = "customerNo")]
    #[schema(example = "81808087811437538")]
    customer_no: String,

    /// Full virtual account number.
    #[serde(rename = "virtualAccountNo")]
    #[schema(example = "   81808087811437538")]
    virtual_account_no: String,

    /// Customer name.
    #[serde(rename = "virtualAccountName")]
    #[schema(example = "ABCD 087811437538")]
    virtual_account_name: String,

    /// Transaction timestamp in RFC3339 format.
    #[serde(rename = "trxDateTime")]
    #[schema(example = "2022-02-26T22:38:39+07:00")]
    trx_date_time: String,

    /// Success transaction reference ID generated by Mandiri.
    #[serde(rename = "referenceNo")]
    #[schema(example = "22022699102100001164")]
    reference_no: String,

    /// Paid amount (Optional).
    #[serde(rename = "paidAmount", skip_serializing_if = "Option::is_none")]
    paid_amount: Option<PaymentResponseAmount>,

    /// Payment request ID from inquiry.
    #[serde(rename = "paymentRequestId")]
    #[schema(example = "7514571400257223828106")]
    payment_request_id: String,

    /// Hexadecimal format of binary bills selection.
    #[serde(rename = "paidBills")]
    #[schema(example = "FFFFFF")]
    paid_bills: String,

    /// N = first attempt; Y = retry attempt.
    #[serde(rename = "flagAdvise")]
    #[schema(example = "N")]
    flag_advise: String,

    /// Payment flag status (00: Success; 06: Failed/Rejected).
    #[serde(rename = "paymentFlagStatus")]
    #[schema(example = "00")]
    payment_flag_status: String,

    /// Payment flag reason.
    #[serde(rename = "paymentFlagReason")]
    payment_flag_reason: PaymentFlagReason,

    /// Additional transaction metadata.
    #[serde(rename = "additionalInfo")]
    additional_info: AdditionalInfo,
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Exam Payment Mandiri API", 
        version = "1.0.0",
        description = "Mandiri Virtual Account Payment Gateway Integration\n\n\
                      **Required Headers for Inquiry & Payment Endpoints:**\n\
                      - Authorization: Bearer {access_token}\n\
                      - Content-Type: application/json\n\
                      - X-TIMESTAMP: yyyy-MM-dd'T'HH:mm:ssTZD\n\
                      - X-SIGNATURE: HMAC signature\n\
                      - X-PARTNER-ID: BMRI\n\
                      - X-EXTERNAL-ID: Unique numeric ID per day\n\
                      - CHANNEL-ID: Mandiri channel identifier"
    ),
    paths(
        health_check,
        payment_inquiry,
        payment_confirm,
        transfer_va_status
    ),
    components(
        schemas(
            HealthResponse,
            ErrorResponse,
            MandiriErrorResponse,
            InquiryRequest,
            InquiryResponse,
            InquiryReason,
            InquiryBillAmount,
            InquiryBillDetail,
            InquiryVirtualAccountData,
            InquiryVaResponse,
            InquiryAmount,
            PaymentConfirmRequest,
            PaymentConfirmResponse,
            PaymentAmount,
            PaymentFlagReason,
            PaymentResponseAmount,
            VirtualAccountData,
            FreeText,
            TransferVAStatusRequest,
            TransferVAStatusResponse,
            TransferVAStatusVirtualAccountData,
            AdditionalInfo
        )
    ),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

struct SecurityAddon;

impl utoipa::Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
        
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "bearer_auth",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .description(Some("Mandiri OAuth2 Bearer Token"))
                        .build()
                ),
            );
        }
    }
}

#[tokio::main]
async fn main() {
    dotenv().ok();

    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_target(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("setting default subscriber failed");

    let config = AppConfig::from_env();

    let db_pool = db::create_pool(&config.database_url)
        .await
        .expect("failed to create DB pool");

    let queue = RedisQueue::new(&config.redis_url, &config.queue_key, config.queue_pop_timeout_secs)
        .await
        .expect("failed to connect to Redis");

    match config.mode {
        AppMode::Api => {
    let state = AppState {
                service_name: config.service_name.clone(),
        db_pool,
                queue,
    };
            if let Err(err) = run_api(state, config.http_port).await {
                error!("api mode exited with error: {:?}", err);
            }
        }
        AppMode::Worker => {
            if let Err(err) = run_worker(queue, db_pool, &config).await {
                error!("worker mode exited with error: {:?}", err);
            }
        }
    }
}

async fn run_api(state: AppState, port: u16) -> Result<(), Box<dyn std::error::Error>> {
    // Configure request timeout (14 seconds - before Mandiri's 15s timeout)
    // This ensures we respond before the bank times out and retries
    let timeout_duration = Duration::from_secs(14);

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/api/webhook/v1.0/transfer-va/inquiry", post(payment_inquiry))
        .route("/api/webhook/v1.0/transfer-va/payment", post(payment_confirm))
        .route("/api/webhook/v1.0/transfer-va/status", post(transfer_va_status))
        .layer(TimeoutLayer::new(timeout_duration))
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
        .with_state(state.clone());
    
    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    info!(
        "Starting server in API mode on http://{addr} (service={})",
        state.service_name
    );

    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn run_worker(
    queue: RedisQueue,
    db_pool: DbPool,
    config: &AppConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    info!(
        "Starting worker mode with concurrency={} queue_key={}",
        config.worker_concurrency, config.queue_key
    );

    let mut handles = Vec::new();

    for worker_idx in 0..config.worker_concurrency {
        let queue_clone = queue.clone();
        let pool_clone = db_pool.clone();
        handles.push(tokio::spawn(async move {
            loop {
                match queue_clone.blocking_pop().await {
                    Ok(Some(job)) => {
                        info!(
                            "worker {} picked job {} (payment_request_id={})",
                            worker_idx, job.job_id, job.payment_request_id
                        );
                        let mut attempt: u8 = 0;
                        let max_attempts = 3;
                        loop {
                            attempt += 1;
                            match process_payment_job(job.clone(), &pool_clone).await {
                                Ok(_) => break,
                                Err(err) => {
                                    error!(
                                        "worker {} failed job {} (attempt {}): {:?}",
                                        worker_idx, job.job_id, attempt, err
                                    );
                                    if attempt >= max_attempts {
                                        break;
                                    }
                                    let backoff = 2_u64.pow(attempt as u32);
                                    sleep(Duration::from_secs(backoff)).await;
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        // Timeout; loop again
                    }
                    Err(err) => {
                        error!(
                            "worker {} redis pop error: {:?}",
                            worker_idx, err
                        );
                        sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    Ok(())
}

async fn process_payment_job(job: PaymentJob, pool: &DbPool) -> Result<(), ServiceError> {
    process_payment_callback(
        pool,
        &job.reference_no,
        &job.payment_request_id,
        &job.virtual_account_no,
        job.paid_amount_minor,
        job.payment_datetime,
        &job.status_code,
        job.raw_payload.clone(),
    )
        .await
    .map(|_| ())
}

#[utoipa::path(
    get,
    path = "/health",
    responses(
        (status = 200, description = "Health status", body = HealthResponse)
    )
)]
async fn health_check(State(state): State<AppState>) -> impl IntoResponse {
    let body = Json(HealthResponse {
        status: "ok".to_string(),
        service: state.service_name,
    });
    (StatusCode::OK, body)
}

#[utoipa::path(
    post,
    path = "/api/webhook/v1.0/transfer-va/inquiry",
    request_body = InquiryRequest,
    params(
        ("Authorization" = String, Header, description = "Bearer Access Token"),
        ("Content-Type" = String, Header, description = "Must be application/json"),
        ("X-TIMESTAMP" = String, Header, description = "Transaction timestamp (yyyy-MM-dd'T'HH:mm:ssTZD)"),
        ("X-SIGNATURE" = String, Header, description = "Mandiri request signature"),
        ("X-PARTNER-ID" = String, Header, description = "Fixed value: BMRI"),
        ("X-EXTERNAL-ID" = String, Header, description = "External numeric ID, unique per day"),
        ("CHANNEL-ID" = String, Header, description = "Mandiri Channel ID")
    ),
    responses(
        (status = 200, description = "Successful", body = InquiryVaResponse),
        (status = 400, description = "Bad request - Invalid field format or mandatory field", body = MandiriErrorResponse),
        (status = 401, description = "Unauthorized - Invalid token", body = MandiriErrorResponse),
        (status = 404, description = "Virtual Account not found, invalid amount, or paid bill", body = MandiriErrorResponse),
        (status = 409, description = "Conflict - Duplicate X-EXTERNAL-ID", body = MandiriErrorResponse),
        (status = 500, description = "Internal Server Error", body = MandiriErrorResponse),
        (status = 504, description = "Time out", body = MandiriErrorResponse)
    )
)]
async fn payment_inquiry(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<InquiryRequest>,
) -> impl IntoResponse {
    if let Err(err) = validate_inquiry_headers(&headers) {
        return map_service_error(err, ApiContext::Inquiry);
    }

    if body.language != "id" && body.language != "en" {
        return map_service_error(
            ServiceError::Validation("Language must be 'id' or 'en'".to_string()),
            ApiContext::Inquiry,
        );
    }

    let bank_amount_minor = match &body.amount {
        Some(a) => match parse_mandiri_amount_to_i64(&a.value) {
            Ok(v) => Some(v),
            Err(err) => return map_service_error(err, ApiContext::Inquiry),
        },
        None => None,
    };

    // Use virtualAccountNo as our internal billing / VA number.
    let billing_number = &body.virtual_account_no;
    // Use inquiryRequestId as our internal client_ref_no.
    let client_ref_no = &body.inquiry_request_id;

    match find_bill_by_billing_number(&state.db_pool, billing_number).await {
        Ok(bill) => {
            let tx_result = upsert_transaction_for_inquiry(
                &state.db_pool,
                &bill,
                client_ref_no,
                bank_amount_minor,
            )
            .await;

            if let Err(err) = tx_result {
                return map_service_error(err, ApiContext::Inquiry);
            }

            // Build Mandiri-compliant inquiry response.
            let total_amount = InquiryBillAmount {
                value: format!("{:.2}", bill.amount as f64),
                currency: "IDR".to_string(),
            };

            let bill_amount = InquiryBillAmount {
                value: format!("{:.2}", bill.amount as f64),
                currency: "IDR".to_string(),
            };

            let bill_detail = InquiryBillDetail {
                bill_code: "01".to_string(),
                bill_name: bill
                    .exam_name
                    .clone()
                    .unwrap_or_else(|| "Uji Kompetensi".to_string()),
                bill_amount,
            };

            let va_data = InquiryVirtualAccountData {
                inquiry_status: Some("00".to_string()),
                inquiry_reason: Some(InquiryReason {
                    english: "Successful".to_string(),
                    indonesia: "Sukses".to_string(),
                }),
                partner_service_id: body.partner_service_id,
                customer_no: body.customer_no,
                virtual_account_no: bill.va_number,
                virtual_account_name: bill.customer_name,
                virtual_account_phone: None,
                total_amount: Some(total_amount),
                fee_amount: Some(InquiryBillAmount {
                    value: "0.00".to_string(),
                    currency: "IDR".to_string(),
                }),
                sub_company: None,
                bill_details: vec![bill_detail],
                free_texts: None,
            };

            let response = InquiryVaResponse {
                response_code: ResponseCodes::INQUIRY_SUCCESS.to_string(),
                response_message: "Successful".to_string(),
                virtual_account_data: va_data,
            };

            (StatusCode::OK, Json(response)).into_response()
        }
        Err(err) => map_service_error(err, ApiContext::Inquiry),
    }
}

#[utoipa::path(
    post,
    path = "/api/webhook/v1.0/transfer-va/payment",
    request_body = PaymentConfirmRequest,
    params(
        ("Authorization" = String, Header, description = "Bearer Access Token"),
        ("Content-Type" = String, Header, description = "Must be application/json"),
        ("X-TIMESTAMP" = String, Header, description = "Transaction timestamp (yyyy-MM-dd'T'HH:mm:ssTZD)"),
        ("X-SIGNATURE" = String, Header, description = "Mandiri request signature"),
        ("X-PARTNER-ID" = String, Header, description = "Fixed value: BMRI"),
        ("X-EXTERNAL-ID" = String, Header, description = "External numeric ID, unique per day"),
        ("CHANNEL-ID" = String, Header, description = "Mandiri Channel ID")
    ),
    responses(
        (status = 200, description = "Successful", body = PaymentConfirmResponse),
        (status = 400, description = "Bad request - Invalid field format or mandatory field", body = MandiriErrorResponse),
        (status = 401, description = "Unauthorized - Invalid token", body = MandiriErrorResponse),
        (status = 404, description = "Invalid bill/virtual account, invalid amount, or paid bill", body = MandiriErrorResponse),
        (status = 409, description = "Conflict - Duplicate X-EXTERNAL-ID", body = MandiriErrorResponse),
        (status = 429, description = "Too many request", body = MandiriErrorResponse),
        (status = 500, description = "Internal Server Error or General error", body = MandiriErrorResponse),
        (status = 504, description = "Time out", body = MandiriErrorResponse)
    )
)]
async fn payment_confirm(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PaymentConfirmRequest>,
) -> impl IntoResponse {
    if let Err(err) = validate_inquiry_headers(&headers) {
        return map_service_error(err, ApiContext::Payment);
    }

    // For now, do not enforce additional body-level validations; fall back to defaults on parse errors.
    let paid_amount_minor = match &body.paid_amount {
        Some(a) => parse_mandiri_amount_to_i64(&a.value).unwrap_or(0),
        None => 0,
    };

    let payment_datetime = DateTime::parse_from_rfc3339(&body.trx_date_time)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());

    let raw = serde_json::to_value(&body).unwrap_or(serde_json::json!({}));

    let job = PaymentJob {
        job_id: Uuid::new_v4().to_string(),
        reference_no: body.reference_no.clone(),
        payment_request_id: body.payment_request_id.clone(),
        virtual_account_no: body.virtual_account_no.clone(),
        paid_amount_minor,
        payment_datetime,
        status_code: "00".to_string(),
        raw_payload: raw,
    };

    if let Err(err) = state.queue.enqueue_payment(&job).await {
        error!("failed to enqueue payment job {}: {:?}", job.job_id, err);
        let body = Json(MandiriErrorResponse {
            response_code: ResponseCodes::PAYMENT_INTERNAL_SERVER_ERROR.to_string(),
            response_message: "Internal Server Error".to_string(),
        });
        return (StatusCode::INTERNAL_SERVER_ERROR, body).into_response();
    }

            let paid_value = body
                .paid_amount
                .as_ref()
                .map(|p| p.value.clone())
                .unwrap_or_else(|| format!("{:.2}", paid_amount_minor as f64));
            let paid_currency = body
                .paid_amount
                .as_ref()
                .map(|p| p.currency.clone())
                .unwrap_or_else(|| "IDR".to_string());

            let va_data = VirtualAccountData {
                payment_flag_reason: PaymentFlagReason {
                    english: "Successful".to_string(),
                    indonesia: Some("Sukses".to_string()),
                },
                partner_service_id: body.partner_service_id,
                customer_no: body.customer_no,
                virtual_account_no: body.virtual_account_no,
                virtual_account_name: body.virtual_account_name,
                virtual_account_phone: None,
                payment_request_id: body.payment_request_id,
                paid_amount: PaymentResponseAmount {
                    value: paid_value,
                    currency: paid_currency,
                },
                trx_date_time: Some(Utc::now().to_rfc3339()),
                free_texts: None,
            };

            let response = PaymentConfirmResponse {
                response_code: ResponseCodes::PAYMENT_SUCCESS.to_string(),
        response_message: "Queued for processing".to_string(),
                virtual_account_data: va_data,
            };
            (StatusCode::OK, Json(response)).into_response()
}

#[utoipa::path(
    post,
    path = "/api/webhook/v1.0/transfer-va/status",
    request_body = TransferVAStatusRequest,
    params(
        ("Authorization" = String, Header, description = "Bearer Access Token"),
        ("Content-Type" = String, Header, description = "Must be application/json"),
        ("X-TIMESTAMP" = String, Header, description = "Transaction timestamp (yyyy-MM-dd'T'HH:mm:ssTZD)"),
        ("X-SIGNATURE" = String, Header, description = "Mandiri request signature"),
        ("X-PARTNER-ID" = String, Header, description = "Fixed value: BMRI"),
        ("X-EXTERNAL-ID" = String, Header, description = "External numeric ID, unique per day"),
        ("CHANNEL-ID" = String, Header, description = "Mandiri Channel ID")
    ),
    responses(
        (status = 200, description = "Status OK", body = TransferVAStatusResponse),
        (status = 400, description = "Bad request - Invalid field format or mandatory field", body = MandiriErrorResponse),
        (status = 401, description = "Unauthorized - Invalid token", body = MandiriErrorResponse),
        (status = 404, description = "Transaction not found", body = MandiriErrorResponse),
        (status = 500, description = "Internal Server Error", body = MandiriErrorResponse),
        (status = 504, description = "Time out", body = MandiriErrorResponse)
    )
)]
async fn transfer_va_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TransferVAStatusRequest>,
) -> impl IntoResponse {
    if let Err(err) = validate_inquiry_headers(&headers) {
        return map_service_error(err, ApiContext::Inquiry);
    }

    // Use inquiryRequestId as the client_ref_no for status lookup
    match get_transaction_status_by_client_ref(&state.db_pool, &body.inquiry_request_id).await {
        Ok((_invoice_number, tx_status, _paid_at, _code)) => {
            // Determine payment flag status
            let payment_flag_status = if tx_status == "PAID" { "00" } else { "06" };
            let payment_flag_reason = if tx_status == "PAID" {
                PaymentFlagReason {
                    english: "Success payment flag".to_string(),
                    indonesia: None,
                }
            } else {
                PaymentFlagReason {
                    english: "Failed payment flag".to_string(),
                    indonesia: None,
                }
            };

            let va_data = TransferVAStatusVirtualAccountData {
                partner_service_id: body.partner_service_id,
                customer_no: body.customer_no,
                virtual_account_no: body.virtual_account_no,
                virtual_account_name: "".to_string(), // Will be populated from DB if needed
                trx_date_time: Utc::now().to_rfc3339(),
                reference_no: "".to_string(), // Will be populated from DB if needed
                paid_amount: None,
                payment_request_id: body.inquiry_request_id,
                paid_bills: "FFFFFF".to_string(),
                flag_advise: "N".to_string(),
                payment_flag_status: payment_flag_status.to_string(),
                payment_flag_reason,
                additional_info: AdditionalInfo {
                    hashed_source_account_no: "".to_string(),
                    channel_code: 6014,
                },
            };

            let response = TransferVAStatusResponse {
                response_code: ResponseCodes::STATUS_SUCCESS.to_string(),
                response_message: "Successful".to_string(),
                virtual_account_data: va_data,
            };

            (StatusCode::OK, Json(response)).into_response()
        }
        Err(err) => map_service_error(err, ApiContext::Status),
    }
}

fn map_service_error(err: ServiceError, context: ApiContext) -> axum::response::Response {
    match err {
        ServiceError::NotFound(msg) => {
            let (response_code, response_message) = if msg.contains("tidak ditemukan") || msg.to_lowercase().contains("not found") {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_VA_NOT_FOUND,
                    ApiContext::Payment => ResponseCodes::PAYMENT_VA_BLOCKED,
                    ApiContext::Status => ResponseCodes::STATUS_TRANSACTION_NOT_FOUND,
                };
                (code, format!("Invalid Bill/Virtual Account not found"))
            } else {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_VA_NOT_FOUND,
                    ApiContext::Payment => ResponseCodes::PAYMENT_VA_BLOCKED,
                    ApiContext::Status => ResponseCodes::STATUS_TRANSACTION_NOT_FOUND,
                };
                (code, msg)
            };
            
            let body = Json(MandiriErrorResponse {
                response_code: response_code.to_string(),
                response_message,
            });
            (StatusCode::NOT_FOUND, body).into_response()
        }
        ServiceError::Validation(msg) => {
            let (response_code, http_status) = if msg.contains("Invalid amount") || msg.to_lowercase().contains("amount") {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_INVALID_AMOUNT,
                    ApiContext::Payment => ResponseCodes::PAYMENT_INVALID_AMOUNT,
                    ApiContext::Status => ResponseCodes::STATUS_TRANSACTION_NOT_FOUND,
                };
                (code, StatusCode::NOT_FOUND)
            } else if msg.contains("Missing required") || msg.contains("mandatory") {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_INVALID_MANDATORY_FIELD,
                    ApiContext::Payment => ResponseCodes::PAYMENT_INVALID_MANDATORY_FIELD,
                    ApiContext::Status => ResponseCodes::STATUS_INVALID_MANDATORY_FIELD,
                };
                (code, StatusCode::BAD_REQUEST)
            } else if msg.contains("format") || msg.contains("Format") {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_INVALID_FIELD_FORMAT,
                    ApiContext::Payment => ResponseCodes::PAYMENT_INVALID_FIELD_FORMAT,
                    ApiContext::Status => ResponseCodes::STATUS_INVALID_FIELD_FORMAT,
                };
                (code, StatusCode::BAD_REQUEST)
            } else if msg.contains("Paid bill") || msg.contains("paid") || msg.contains("already") {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_PAID_BILL,
                    ApiContext::Payment => ResponseCodes::PAYMENT_PAID_BILL,
                    ApiContext::Status => ResponseCodes::STATUS_TRANSACTION_NOT_FOUND,
                };
                (code, StatusCode::NOT_FOUND)
            } else {
                let code = match context {
                    ApiContext::Inquiry => ResponseCodes::INQUIRY_BAD_REQUEST,
                    ApiContext::Payment => ResponseCodes::PAYMENT_BAD_REQUEST,
                    ApiContext::Status => ResponseCodes::STATUS_GENERAL_ERROR,
                };
                (code, StatusCode::BAD_REQUEST)
            };
            
            let body = Json(MandiriErrorResponse {
                response_code: response_code.to_string(),
                response_message: msg,
            });
            (http_status, body).into_response()
        }
        ServiceError::Conflict(msg) => {
            let code = match context {
                ApiContext::Inquiry => ResponseCodes::INQUIRY_CONFLICT_DUPLICATE_EXTERNAL_ID,
                ApiContext::Payment => ResponseCodes::PAYMENT_CONFLICT_DUPLICATE_EXTERNAL_ID,
                ApiContext::Status => ResponseCodes::STATUS_CONFLICT_DUPLICATE_EXTERNAL_ID,
            };
            let body = Json(MandiriErrorResponse {
                response_code: code.to_string(),
                response_message: format!("Conflict - {}", msg),
            });
            (StatusCode::CONFLICT, body).into_response()
        }
        ServiceError::Db(e) => {
            error!("database error: {:?}", e);
            let code = match context {
                ApiContext::Inquiry => ResponseCodes::INQUIRY_INTERNAL_SERVER_ERROR,
                ApiContext::Payment => ResponseCodes::PAYMENT_INTERNAL_SERVER_ERROR,
                ApiContext::Status => ResponseCodes::STATUS_GENERAL_ERROR,
            };
            let body = Json(MandiriErrorResponse {
                response_code: code.to_string(),
                response_message: "Internal Server Error".to_string(),
            });
            (StatusCode::INTERNAL_SERVER_ERROR, body).into_response()
        }
    }
}

/// Validate mandatory Mandiri headers for inquiry requests.
/// Set SKIP_MANDIRI_HEADER_VALIDATION=true environment variable to disable validation for debugging.
fn validate_inquiry_headers(headers: &HeaderMap) -> Result<(), ServiceError> {
    // Check if header validation is disabled for debugging
    if std::env::var("SKIP_MANDIRI_HEADER_VALIDATION")
        .map(|v| v.to_lowercase() == "true")
        .unwrap_or(false)
    {
        info!("Header validation skipped for debugging purposes");
        return Ok(());
    }
    // Check presence of all required headers
    let required_headers = [
        "Authorization",
        "Content-Type",
        "X-TIMESTAMP",
        "X-SIGNATURE",
        "X-PARTNER-ID",
        "X-EXTERNAL-ID",
        "CHANNEL-ID",
    ];

    for name in required_headers {
        if headers.get(name).is_none() {
            return Err(ServiceError::Validation(format!(
                "Missing required header: {}",
                name
            )));
        }
    }

    // Validate Content-Type
    if let Some(value) = headers.get("Content-Type") {
        if let Ok(s) = value.to_str() {
            if !s.to_ascii_lowercase().starts_with("application/json") {
                return Err(ServiceError::Validation(
                    "Content-Type must be application/json".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "Content-Type header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate Authorization header (Bearer token format)
    if let Some(value) = headers.get("Authorization") {
        if let Ok(auth_str) = value.to_str() {
            if !auth_str.starts_with("Bearer ") {
                return Err(ServiceError::Validation(
                    "Authorization header must start with 'Bearer '".to_string(),
                ));
            }
            // Check that there's actually a token after "Bearer "
            let token_part = auth_str.strip_prefix("Bearer ").unwrap_or("");
            if token_part.trim().is_empty() {
                return Err(ServiceError::Validation(
                    "Authorization header must contain a Bearer token".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "Authorization header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate X-TIMESTAMP (RFC3339 format)
    if let Some(value) = headers.get("X-TIMESTAMP") {
        if let Ok(timestamp_str) = value.to_str() {
            // Try to parse as RFC3339 datetime
            if DateTime::parse_from_rfc3339(timestamp_str).is_err() {
                return Err(ServiceError::Validation(
                    "X-TIMESTAMP must be valid RFC3339 format (e.g., 2025-01-01T12:34:56+07:00)".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "X-TIMESTAMP header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate X-SIGNATURE (must not be empty)
    if let Some(value) = headers.get("X-SIGNATURE") {
        if let Ok(sig_str) = value.to_str() {
            if sig_str.trim().is_empty() {
                return Err(ServiceError::Validation(
                    "X-SIGNATURE header must not be empty".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "X-SIGNATURE header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate X-PARTNER-ID (must be "BMRI")
    if let Some(value) = headers.get("X-PARTNER-ID") {
        if let Ok(partner_id) = value.to_str() {
            if partner_id != "BMRI" {
                return Err(ServiceError::Validation(
                    "X-PARTNER-ID must be 'BMRI'".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "X-PARTNER-ID header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate X-EXTERNAL-ID (must be numeric string, typically 13-19 digits)
    if let Some(value) = headers.get("X-EXTERNAL-ID") {
        if let Ok(external_id) = value.to_str() {
            if external_id.trim().is_empty() {
                return Err(ServiceError::Validation(
                    "X-EXTERNAL-ID header must not be empty".to_string(),
                ));
            }
            // Check if it's numeric (allow leading/trailing whitespace)
            if external_id.trim().chars().any(|c| !c.is_numeric()) {
                return Err(ServiceError::Validation(
                    "X-EXTERNAL-ID must be numeric".to_string(),
                ));
            }
            // Check reasonable length (Mandiri typically uses 13-19 digit external IDs)
            let trimmed_len = external_id.trim().len();
            if trimmed_len < 10 || trimmed_len > 25 {
                return Err(ServiceError::Validation(
                    "X-EXTERNAL-ID length is invalid (expected 10-25 digits)".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "X-EXTERNAL-ID header contains invalid characters".to_string(),
            ));
        }
    }

    // Validate CHANNEL-ID (must be numeric string, typically 4 digits)
    if let Some(value) = headers.get("CHANNEL-ID") {
        if let Ok(channel_id) = value.to_str() {
            if channel_id.trim().is_empty() {
                return Err(ServiceError::Validation(
                    "CHANNEL-ID header must not be empty".to_string(),
                ));
            }
            // Check if it's numeric
            if channel_id.trim().chars().any(|c| !c.is_numeric()) {
                return Err(ServiceError::Validation(
                    "CHANNEL-ID must be numeric".to_string(),
                ));
            }
            // Check reasonable length (Mandiri typically uses 4-digit channel IDs)
            let trimmed_len = channel_id.trim().len();
            if trimmed_len < 1 || trimmed_len > 10 {
                return Err(ServiceError::Validation(
                    "CHANNEL-ID length is invalid (expected 1-10 digits)".to_string(),
                ));
            }
        } else {
            return Err(ServiceError::Validation(
                "CHANNEL-ID header contains invalid characters".to_string(),
            ));
        }
    }

    Ok(())
}

/// Parse Mandiri amount string (16,2) into integer rupiah amount.
/// Only supports whole-rupiah amounts (fractional part must be .00 if present).
fn parse_mandiri_amount_to_i64(value: &str) -> Result<i64, ServiceError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ServiceError::Validation(
            "Amount value must not be empty".to_string(),
        ));
    }

    if let Some(dot_pos) = trimmed.find('.') {
        let (int_part, frac_part_with_dot) = trimmed.split_at(dot_pos);
        let frac_part = &frac_part_with_dot[1..]; // skip '.'

        if frac_part != "00" {
            return Err(ServiceError::Validation(
                "Amount fraction must be '00' for IDR".to_string(),
            ));
        }

        int_part
            .parse::<i64>()
            .map_err(|_| ServiceError::Validation("Invalid amount format".to_string()))
    } else {
        trimmed
            .parse::<i64>()
            .map_err(|_| ServiceError::Validation("Invalid amount format".to_string()))
    }
}


