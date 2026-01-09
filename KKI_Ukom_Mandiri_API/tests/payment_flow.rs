use rust_endpoint_template::db;
use sqlx::PgPool;

async fn setup_test_db() -> PgPool {
    let database_url = std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .expect("TEST_DATABASE_URL or DATABASE_URL must be set for tests");

    db::create_pool(&database_url)
        .await
        .expect("failed to create test DB pool")
}

#[tokio::test]
#[ignore]
async fn can_create_pool_for_tests() {
    let pool = setup_test_db().await;
    // Simple sanity check that we can ping the database.
    let row: (i32,) = sqlx::query_as("SELECT 1")
        .fetch_one(&pool)
        .await
        .expect("DB must be reachable");
    assert_eq!(row.0, 1);
}


