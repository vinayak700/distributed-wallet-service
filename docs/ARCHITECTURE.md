# 📐 Distributed Wallet Service — Architecture Document

---

## 1. High-Level Design (HLD)

```mermaid
graph TB
    Client["🖥️ Client (REST)"]

    subgraph Infrastructure
        PG["PostgreSQL"]
        KF["Apache Kafka"]
        ST["Stripe API"]
        BR["Brevo Email API"]
    end

    subgraph Microservices
        US["User Service :8081"]
        AS["Account Service :8085"]
        TS["Transaction Service :8082"]
        PG_SVC["Payment Gateway :8083"]
        BRS["Bank Reconciliation :8086"]
        NS["Notification Service :8087"]
    end

    Client -->|REST| US
    Client -->|REST| AS
    Client -->|REST| TS
    Client -->|REST| BRS

    US -->|JWT Auth| AS
    US -->|Kafka: USER-CREATED| KF
    TS -->|Kafka: *-REQUEST| KF
    KF -->|*-REQUEST| PG_SVC
    PG_SVC -->|Kafka: *-SUCCESS| KF
    KF -->|*-SUCCESS| AS
    KF -->|*-SUCCESS| TS
    KF -->|*-SUCCESS| BRS
    KF -->|All Events| NS

    US & AS & TS & PG_SVC & BRS -->|Read/Write| PG
    PG_SVC -->|Charges| ST
    BRS -->|Reconcile| ST
    NS -->|Send Email| BR
```

### Key Design Decisions
| Decision | Rationale |
|----------|-----------|
| **Event-driven via Kafka** | Decouples services; payment processing is async and resilient |
| **Shared PostgreSQL** | Single DB instance with JPA `ddl-auto: update` per service (shared schema) |
| **JWT across services** | Stateless auth; each service independently validates tokens |
| **Stripe for payments** | Industry-standard payment processor with webhook support |

---

## 2. Kafka Event Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant TS as Transaction Service
    participant K as Kafka
    participant PG as Payment Gateway
    participant AS as Account Service
    participant BRS as Bank Reconciliation
    participant NS as Notification Service

    C->>TS: POST /deposit
    TS->>K: DEPOSIT-REQUEST
    K->>PG: consume DEPOSIT-REQUEST
    PG->>PG: Charge via Stripe
    PG->>K: DEPOSIT-SUCCESS
    K->>AS: consume → credit balance
    K->>TS: consume → update tx status
    K->>BRS: consume → log for reconciliation
    K->>NS: consume → send email
```

### All Kafka Topics

| Topic | Producer | Consumers |
|-------|----------|-----------|
| `USER-CREATED` | User Service | Notification Service |
| `DEPOSIT-REQUEST` | Transaction Service | Payment Gateway |
| `DEPOSIT-SUCCESS` | Payment Gateway | Account, Transaction, Bank Recon, Notification |
| `WITHDRAW-REQUEST` | Transaction Service | Payment Gateway |
| `WITHDRAW-SUCCESS` | Payment Gateway | Account, Bank Recon, Notification |
| `TRANSFER-REQUEST` | Transaction Service | Payment Gateway |
| `TRANSFER-SUCCESS` | Payment Gateway | Account, Bank Recon, Notification |
| `RECONCILIATION-STARTED` | Bank Recon | Bank Recon (self) |
| `RECONCILIATION-FINISHED` | Bank Recon | Notification Service |

---

## 3. Low-Level Design (LLD)

### 3.1 Entity Relationship Diagram

```mermaid
erDiagram
    USER ||--o{ USER_PROFILE : has
    USER }o--o{ ROLE : has
    USER ||--o{ ACCOUNT : owns
    USER ||--o{ TRANSACTION : initiates
    TRANSACTION ||--o| PAYMENT : generates
    TRANSACTION ||--o| RECONCILIATION : reconciled_by

    USER {
        Long id PK
        String email UK
        String password
        String firstName
        String lastName
        String mobileNumber
        String stripeCustomerId
    }

    USER_PROFILE {
        Long id PK
        Long userId FK
        String kycStatus
        byte[] profileImage
    }

    ROLE {
        Long id PK
        String name
    }

    ACCOUNT {
        Long id PK
        Long userId FK
        BigDecimal balance
        String accountType
        String accountStatus
    }

    TRANSACTION {
        Long id PK
        Long userId FK
        String type
        BigDecimal amount
        String status
        String stripePaymentId
        Timestamp createdAt
    }

    PAYMENT {
        Long id PK
        String stripeChargeId
        BigDecimal amount
        String status
        String currency
    }

    RECONCILIATION {
        UUID reconciliationId PK
        String status
        int matchedCount
        int mismatchedCount
        Timestamp startedAt
        Timestamp completedAt
    }
```

### 3.2 Service Internals

```
┌─────────────────────────────────────────────────────┐
│                   Each Microservice                 │
├─────────────────────────────────────────────────────┤
│  Controller Layer     → REST endpoints + validation │
│  Service Layer        → Business logic              │
│  Repository Layer     → JPA/PostgreSQL              │
│  Security Layer       → JWT filter + Spring Security│
│  Kafka Layer          → Producer / Consumer configs │
│  Exception Layer      → Global handler + custom exc │
│  DTO/Mapper Layer     → Request/Response mapping    │
└─────────────────────────────────────────────────────┘
```

---

## 4. API Flow Summary

### User Registration Flow
```
POST /api/v1/auth/register
  → Validate input
  → Hash password (BCrypt)
  → Save User + assign ROLE_USER
  → Create Stripe Customer (Stripe API)
  → Publish USER-CREATED to Kafka
  → Return JWT token
```

### Deposit Flow
```
POST /api/v1/transactions/deposit
  → Authenticate via JWT
  → Create Transaction (status=PENDING)
  → Publish DEPOSIT-REQUEST to Kafka
  → Payment Gateway consumes → charges Stripe
  → Publishes DEPOSIT-SUCCESS to Kafka
  → Account Service consumes → credits wallet balance
  → Transaction Service consumes → updates status to SUCCESS
  → Notification Service consumes → sends email
```

### Transfer (P2P) Flow
```
POST /api/v1/transactions/transfer
  → Authenticate via JWT
  → Validate sender has sufficient balance
  → Create Transaction (status=PENDING)
  → Publish TRANSFER-REQUEST to Kafka
  → Payment Gateway consumes → processes transfer
  → Publishes TRANSFER-SUCCESS to Kafka
  → Account Service consumes → debit sender, credit receiver
  → Bank Reconciliation consumes → log for audit
```

### Reconciliation Flow
```
POST /api/v1/reconciliation/start
  → Fetch internal transactions from DB
  → Fetch Stripe charges via API
  → Compare records → detect mismatches
  → Publish RECONCILIATION-STARTED to Kafka
  → After processing → Publish RECONCILIATION-FINISHED
  → Notification Service → sends report email
```

---

## 5. Tech Stack Quick Reference

| Layer | Technology |
|-------|-----------|
| Language | Java 17 |
| Framework | Spring Boot 3.x |
| Security | Spring Security + JWT |
| Database | PostgreSQL 13+ |
| ORM | Spring Data JPA / Hibernate |
| Messaging | Apache Kafka |
| Payments | Stripe API |
| Email | Brevo (Sendinblue) |
| Build | Maven (multi-module) |
| Container | Docker + Docker Compose |
