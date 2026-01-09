# KKI Ukom Mandiri Payment API

A Rust HTTP API for Mandiri Virtual Account payment processing, implementing Mandiri's VA API specification.

## Features

- Mandiri-compliant Virtual Account inquiry and payment confirmation
- Comprehensive header validation for all required Mandiri headers
- Transaction tracking with idempotency handling
- PostgreSQL database integration
- Automatic participant registration on successful payment
- Support for both individual (MANDIRI) and batch (KOLEKTIF) payments
- Swagger/OpenAPI documentation
- Structured logging with `tracing`

## Requirements

- Rust toolchain (`rustup`, `cargo`, etc.)
- PostgreSQL database
- Python 3.9+ (for testing with pytest)

## Configuration

Create a `.env` file in the project root:

```bash
# Database URL (choose one)
DATABASE_URL="postgresql://user:password@localhost/dbname?sslmode=require"

# Optional: Override default port (3000)
PORT=3000

# Debug: Skip header validation for testing (default: false)
SKIP_MANDIRI_HEADER_VALIDATION=false
```

## Running the server

```bash
cargo run
```

By default, the server listens on port `3000`. You can override this with the `PORT` environment variable.

## Debug Options

For development and testing, you can disable Mandiri header validation:

```bash
SKIP_MANDIRI_HEADER_VALIDATION=true cargo run
```

This allows testing endpoints without providing all required Mandiri headers.

## API Endpoints

### Health Check
- `GET /health`
  - Returns service health status

### Mandiri VA Endpoints
- `POST /api/webhook/v1.0/transfer-va/inquiry` - Virtual Account inquiry
- `POST /api/webhook/v1.0/transfer-va/payment` - Payment confirmation
- `POST /api/webhook/v1.0/transfer-va/status` - Transaction status check

All Mandiri endpoints require specific headers as per the API specification.

### Documentation
- `GET /docs` - Swagger UI documentation
- `GET /api-docs/openapi.json` - OpenAPI specification

## Testing

Install Python dependencies and run tests:

```bash
pip install -r requirements.txt
pytest test_mandiri_endpoints.py -v
```

Edit `test_mandiri_endpoints.py` to configure test VA numbers and amounts.


