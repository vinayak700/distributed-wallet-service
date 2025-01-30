# 🌐 Distributed Wallet Service

A high-performance, distributed payment gateway and e-wallet system built with **Java 17, Spring Boot, and Apache Kafka**. Designed for scalability, resilience, and event-driven architecture.

![Java](https://img.shields.io/badge/Java-17-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.x-green)
![Kafka](https://img.shields.io/badge/Kafka-Event%20Driven-black)
![Docker](https://img.shields.io/badge/Docker-Ready-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Relational-blue)
![Stripe](https://img.shields.io/badge/Stripe-Payments-blueviolet)

---

## 🏗 System Architecture

This project follows a **Microservices Architecture** with **Event-Driven Communication** via Apache Kafka.

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│   Client    │────▶│  User Service    │────▶│  Account Service    │
│  (REST API) │     │  (Auth & JWT)    │     │  (Wallet & Balance) │
└─────────────┘     └──────────────────┘     └─────────────────────┘
                            │                          │
                            ▼                          ▼
                    ┌──────────────────┐     ┌─────────────────────┐
                    │ Transaction Svc  │────▶│ Payment Gateway Svc │
                    │ (Orchestration)  │     │ (Stripe Integration)│
                    └──────────────────┘     └─────────────────────┘
                            │                          │
                            ▼                          ▼
                    ┌──────────────────┐     ┌─────────────────────┐
                    │  Notification    │◀────│ Bank Reconciliation │
                    │  Service (Email) │     │ Service (Async)     │
                    └──────────────────┘     └─────────────────────┘
                            ▲                          ▲
                            └──────── Apache Kafka ────┘
```

### Core Microservices

| Service | Port | Responsibility |
|---------|------|----------------|
| **User Service** | `8081` | User registration, JWT authentication, profile management, Stripe customer creation |
| **Transaction Service** | `8082` | Orchestrates money transfers — Deposit, Withdraw, and Peer-to-Peer |
| **Payment Gateway Service** | `8083` | Integrates with Stripe API to process charges and manage payment accounts |
| **Account Service** | `8085` | Manages wallet balances; listens to Kafka events to credit/debit accounts |
| **Bank Reconciliation Service** | `8086` | Asynchronous service that reconciles internal transactions against Stripe records |
| **Notification Service** | `8087` | Listens to Kafka events and sends transactional emails via Brevo (Sendinblue) |

### Communication Patterns

- **Synchronous**: REST APIs for client-facing operations
- **Asynchronous**: Apache Kafka topics for inter-service events (`USER-CREATED`, `DEPOSIT-REQUEST`, `DEPOSIT-SUCCESS`, `TRANSFER-REQUEST`, `TRANSFER-SUCCESS`, `WITHDRAW-REQUEST`, etc.)

---

## 🛠 Tech Stack

| Category | Technology |
|----------|------------|
| **Language** | Java 17 |
| **Framework** | Spring Boot 3.x, Spring Security, Spring Data JPA |
| **Database** | PostgreSQL |
| **Message Broker** | Apache Kafka (with Zookeeper) |
| **Payments** | Stripe API |
| **Email** | Brevo (formerly Sendinblue) |
| **Auth** | JWT (JSON Web Token) |
| **Containerization** | Docker, Docker Compose |
| **Build Tool** | Maven (multi-module) |

---

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Java 17 *(optional, if running locally without Docker)*

### 1. Clone the Repository

```bash
git clone https://github.com/vinayak700/distributed-wallet-service.git
cd distributed-wallet-service
```

### 2. Configure Environment Variables

```bash
cp .env.example .env
```

Edit `.env` and fill in your actual values:

```env
JWT_SECRET=your_jwt_secret_key
STRIPE_API_KEY=sk_test_your_stripe_key
STRIPE_WEBHOOK_SECRET=whsec_your_webhook_secret
BREVO_API_KEY=xkeysib-your_brevo_key
SUPER_ADMIN_PASSWORD=YourSecurePassword
```

### 3. Launch with Docker Compose

```bash
cd payment-gateway-services
docker-compose up --build -d
```

All services will start automatically with their dependencies.

### 4. Verify Services

| Service | Health Check |
|---------|-------------|
| User Service | `http://localhost:8081` |
| Transaction Service | `http://localhost:8082` |
| Payment Gateway | `http://localhost:8083` |
| Account Service | `http://localhost:8085` |
| Bank Reconciliation | `http://localhost:8086` |
| Notification Service | `http://localhost:8087` |
| Kafka UI | `http://localhost:8080` |

---

## 🧪 API Testing

### Register a User

```bash
curl -X POST http://localhost:8081/api/v1/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "firstName": "John",
    "lastName": "Doe",
    "email": "john@example.com",
    "password": "password123",
    "mobileNumber": "1234567890"
  }'
```

### Login

```bash
curl -X POST http://localhost:8081/api/v1/auth/authenticate \
  -H "Content-Type: application/json" \
  -d '{
    "email": "john@example.com",
    "password": "password123"
  }'
```

Use the returned JWT token in the `Authorization: Bearer <token>` header for subsequent requests.

### Swagger API Docs

When running, Swagger UI is available at:
- User Service: `http://localhost:8081/swagger-ui.html`
- Account Service: `http://localhost:8085/swagger-ui.html`

---

## 📂 Project Structure

```
distributed-wallet-service/
├── payment-gateway-services/
│   ├── common/                          # Shared DTOs, Events, and Utilities
│   ├── user-service/                    # Auth & User Profile Management
│   ├── account-service/                 # Wallet & Balance Logic
│   ├── transaction-service/             # Transaction Orchestration
│   ├── payment-gateway-service/         # Stripe Payment Integration
│   ├── bank-reconciliation-service/     # Async Reconciliation Engine
│   ├── notification-service/            # Email Notification Consumer
│   ├── docker-compose.yml               # Full-stack orchestration
│   └── pom.xml                          # Maven parent POM
├── .env.example                         # Environment variable template
└── README.md
```

---

## 🔐 Security

- All secrets are externalized via environment variables (never committed to source)
- JWT-based stateless authentication across all services
- Spring Security configured per-service with role-based access control
- Stripe webhook signature verification for payment integrity

---

## ⚖️ License

MIT License
