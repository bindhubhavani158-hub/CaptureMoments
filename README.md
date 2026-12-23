# CaptureMoments — Cloud-Based Photographer Booking Platform

**CaptureMoments** is a full-stack photographer reservation, studio availability scheduling, and notification platform built with **Python Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, **Amazon CloudWatch**, and a responsive HTML5 / CSS3 / JavaScript editorial frontend.

It runs seamlessly in two modes:

- **AWS Cloud Mode:** Persists records in Amazon DynamoDB, sends email/event alerts through Amazon SNS, emits custom metrics to Amazon CloudWatch, and authenticates securely via an attached **EC2 IAM Instance Profile** (no hardcoded credentials).
- **Local Demo Mode:** Automatically activates when AWS credentials or tables are unavailable, persisting all studios, availability windows, bookings, reviews, users, and simulated SNS alerts in `instance/demo_data.json`.

---

## 1. Application Screenshots

### Homepage

The homepage introduces the CaptureMoments marketplace, provides photographer search filters, and highlights platform availability.

![CaptureMoments homepage](docs/screenshots/homepage.webp)

### Photographer Listings

The photographer directory displays photographer portfolios, locations, ratings, descriptions, hourly rates, next available slots, and booking actions.

![CaptureMoments photographer listings](docs/screenshots/photographer-listings.webp)

---

## 2. Problem Statement

Clients seeking photographers often rely on fragmented phone calls, social messages, and manual spreadsheets, leading to double-booked dates, unclear package pricing, and missed confirmations. **CaptureMoments** centralizes photographer discovery, real-time slot scheduling, reservation approvals, and automated notifications on a reliable AWS architecture.

---

## 3. Key Features

- **Curated Photographer Discovery:** Search and filter studios by specialty (`Wedding`, `Portrait`, `Fashion`, `Event`, `Product`, `Destination`), city, open shoot date, rate, and rating.
- **Portfolio Galleries & Transparent Packages:** Lightbox image galleries, equipment details, tiered session packages with server-side price calculation, and verified client reviews.
- **Atomic Availability & Double-Booking Prevention:** Both local demo mode and Amazon DynamoDB (`ConditionExpression`) lock time slots atomically during booking creation and reschedule workflows.
- **Centralized Booking Lifecycle Console:** Full CRUD workflow supporting `pending`, `confirmed`, `declined`, `completed`, and `cancelled` states, live rescheduling onto open slots, detailed drawer view, search/tab filters, and formula-safe CSV export.
- **Photographer Schedule Manager:** Publish single or multi-day consecutive slots, apply quick presets, toggle `available` / `blocked`, delete unbooked slots, and edit studio profiles.
- **Role-Based Authentication:** Salted password hashing (`werkzeug.security`), client and photographer registration (new photographer accounts auto-provision a bookable studio profile and initial slots), plus one-click demo persona sign-in on `/auth`.
- **Amazon SNS Notification Center & CloudWatch Telemetry:** Dispatches real SNS alerts (or local simulations) on booking events, supports manual test alerts, displays live API request counts, error rates, p95 latency, and DynamoDB/IAM status.

---

## 4. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.12, Flask 3.1, Gunicorn |
| AWS SDK | Boto3 / Botocore (default credential provider chain) |
| Database | Amazon DynamoDB (6 tables, PAY_PER_REQUEST) / Local JSON (`instance/demo_data.json`) |
| Notifications | Amazon SNS (email/JSON topic) / Local simulation log |
| Monitoring | Amazon CloudWatch custom metrics + in-app telemetry |
| Security | AWS IAM Roles & EC2 Instance Profiles (least privilege) |
| Hosting | Amazon EC2 (Ubuntu / Amazon Linux 2023) |
| Frontend | HTML5, Vanilla CSS3, Vanilla JavaScript |

---

## 5. Project Folder Structure

```text
CaptureMoments/
├── app.py                      # Single-file Flask backend (routes, REST API, AWS + local store)
├── requirements.txt            # Python dependencies
├── README.md                   # Complete architecture & AWS deployment guide
├── .gitignore                  # Excludes .venv, secrets, and temp files
├── .env.example                # Non-secret environment configuration template
├── aws/
│   ├── dynamodb-schema.json    # DynamoDB table schemas (PAY_PER_REQUEST)
│   └── iam-policy.json         # Least-privilege IAM policy for EC2 instance profile
├── docs/
│   └── screenshots/
│       ├── homepage.webp
│       └── photographer-listings.webp
├── templates/
│   ├── base.html               # Shared layout, navigation, mode indicator, footer
│   ├── index.html              # Editorial homepage with search & featured roster
│   ├── photographers.html      # Full searchable/filterable directory
│   ├── photographer_detail.html# Gallery lightbox, packages, slot picker, booking & reviews
│   ├── bookings.html           # Centralized booking console + reschedule modal + CSV export
│   ├── schedule.html           # Photographer availability manager & profile editor
│   ├── notifications.html      # SNS log, test sender & CloudWatch telemetry console
│   └── auth.html               # Sign In / Register (Client & Photographer)
├── static/
│   ├── css/
│   │   └── style.css           # Editorial gallery design system & responsive grid
│   ├── js/
│   │   └── script.js           # Shared API helper, toast alerts, modal & card renderer
│   └── images/                 # Studio photography assets
└── instance/
    └── demo_data.json          # Persistent local demo storage (auto-seeded on first run)
```

---

## 6. Application Architecture

```mermaid
flowchart LR
    Client["Client / Photographer / Admin Browser"] -->|"HTTP/HTTPS"| EC2["Amazon EC2 (Nginx + Gunicorn + Flask app.py)"]
    EC2 -->|"IAM Instance Profile (No Keys)"| IAM["AWS IAM Role"]
    EC2 -->|"Boto3 CRUD + Conditional Locks"| DDB["Amazon DynamoDB (6 Tables)"]
    EC2 -->|"Boto3 Publish Events"| SNS["Amazon SNS Topic"]
    SNS -->|"Email Alerts"| Inbox["Clients & Photographers"]
    EC2 -->|"Custom Metrics / Logs"| CW["Amazon CloudWatch"]
```

---

## 7. Amazon DynamoDB Table Design

All tables use `PAY_PER_REQUEST` billing for zero-maintenance scaling (see `aws/dynamodb-schema.json`).

| Table Name | Partition Key | Sort Key | Purpose |
| --- | --- | --- | --- |
| `CaptureMoments_Users` | `user_id` (S) | — | Client, photographer, and admin profiles (`email-index` GSI) |
| `CaptureMoments_Photographers` | `photographer_id` (S) | — | Studio profiles, specialties, hourly rates, packages, ratings |
| `CaptureMoments_Availability` | `photographer_id` (S) | `slot_key` (`YYYY-MM-DD#HH:MM`, S) | Time slots with `available` / `booked` / `blocked` status |
| `CaptureMoments_Bookings` | `booking_id` (S) | — | Reservations, venue details, package totals, lifecycle status |
| `CaptureMoments_Reviews` | `photographer_id` (S) | `review_id` (S) | Client ratings and feedback |
| `CaptureMoments_Notifications` | `notification_id` (S) | `created_at` (S) | Audit log of SNS notifications and delivery status |

### AWS CLI Table Creation Commands

```bash
export AWS_REGION=ap-south-1

aws dynamodb create-table --region "$AWS_REGION" \
  --table-name CaptureMoments_Users \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"email-index","KeySchema":[{"AttributeName":"email","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$AWS_REGION" \
  --table-name CaptureMoments_Photographers \
  --attribute-definitions AttributeName=photographer_id,AttributeType=S \
  --key-schema AttributeName=photographer_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$AWS_REGION" \
  --table-name CaptureMoments_Availability \
  --attribute-definitions AttributeName=photographer_id,AttributeType=S AttributeName=slot_key,AttributeType=S \
  --key-schema AttributeName=photographer_id,KeyType=HASH AttributeName=slot_key,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$AWS_REGION" \
  --table-name CaptureMoments_Bookings \
  --attribute-definitions AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$AWS_REGION" \
  --table-name CaptureMoments_Reviews \
  --attribute-definitions AttributeName=photographer_id,AttributeType=S AttributeName=review_id,AttributeType=S \
  --key-schema AttributeName=photographer_id,KeyType=HASH AttributeName=review_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$AWS_REGION" \
  --attribute-definitions AttributeName=notification_id,AttributeType=S AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH AttributeName=created_at,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

---

## 8. AWS IAM Role & Least-Privilege Policy

1. Open **IAM → Policies → Create Policy** and paste `aws/iam-policy.json` (replace `${AWS_REGION}` and `${AWS_ACCOUNT_ID}` with your actual region and account ID).
2. Open **IAM → Roles → Create Role → AWS Service → EC2**.
3. Attach the newly created `CaptureMomentsEC2Policy`.
4. Name the role `CaptureMomentsEC2Role` and attach it to your EC2 instance via **Actions → Security → Modify IAM role**.

> **Security Guarantee:** `app.py` never reads, stores, or hardcodes `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY`. On EC2, Boto3 automatically obtains short-lived credentials from the instance metadata service (IMDSv2).

---

## 9. Amazon SNS Topic Configuration

```bash
# 1. Create the SNS topic
aws sns create-topic --region ap-south-1 --name CaptureMoments-Booking-Notifications

# 2. Subscribe studio / admin email (confirm the subscription link in your inbox)
aws sns subscribe --region ap-south-1 \
  --topic-arn arn:aws:sns:ap-south-1:<ACCOUNT_ID>:CaptureMoments-Booking-Notifications \
  --protocol email \
  --notification-endpoint admin@capturemoments.studio
```

SNS events emitted by CaptureMoments:

- `BOOKING_CREATED` — notifies both client and photographer
- `BOOKING_CONFIRMED` — notifies client of confirmed studio lock
- `BOOKING_DECLINED` — notifies client that the slot has been reopened
- `BOOKING_RESCHEDULED` — notifies both parties with old/new timestamps
- `BOOKING_CANCELLED` — notifies both parties and frees the calendar slot
- `BOOKING_COMPLETED` — invites the client to post a review
- `SYSTEM_TEST` — dispatched manually from `/notifications`

---

## 10. Local Installation & Execution

```bash
# 1. Create and activate virtual environment
python3 -m venv .venv

# Windows:
.venv\Scripts\activate

# macOS / Linux:
source .venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run in Local Demo Mode (no AWS credentials needed)
python app.py
```

Open [http://127.0.0.1:5000](http://127.0.0.1:5000) in your browser.

### Pre-Seeded Demo Accounts

| Role | Email | Password |
| --- | --- | --- |
| Client | `aarav.mehta@example.com` | `ClientDemo@123` |
| Photographer | `ananya@capturemoments.studio` | `StudioDemo@123` |
| Admin | `admin@capturemoments.studio` | `AdminDemo@123` |

---

## 11. Environment Variable Configuration

Copy `.env.example` to `.env` for overrides (non-secret values only):

| Variable | Default | Description |
| --- | --- | --- |
| `STORAGE_MODE` | `auto` | `auto` (detect AWS IAM + DynamoDB, else local), `aws`, or `local` |
| `AWS_REGION` | `ap-south-1` | Target AWS region |
| `CAPTUREMOMENTS_USERS_TABLE` | `CaptureMoments_Users` | DynamoDB users table name |
| `CAPTUREMOMENTS_PHOTOGRAPHERS_TABLE` | `CaptureMoments_Photographers` | DynamoDB photographers table name |
| `CAPTUREMOMENTS_AVAILABILITY_TABLE` | `CaptureMoments_Availability` | DynamoDB availability table name |
| `CAPTUREMOMENTS_BOOKINGS_TABLE` | `CaptureMoments_Bookings` | DynamoDB bookings table name |
| `CAPTUREMOMENTS_REVIEWS_TABLE` | `CaptureMoments_Reviews` | DynamoDB reviews table name |
| `CAPTUREMOMENTS_NOTIFICATIONS_TABLE` | `CaptureMoments_Notifications` | DynamoDB notification log table name |
| `SNS_TOPIC_ARN` | *(empty)* | SNS Topic ARN (leave empty for local simulation) |
| `CLOUDWATCH_NAMESPACE` | `CaptureMoments/App` | Custom CloudWatch metrics namespace |
| `ENABLE_CLOUDWATCH_METRICS` | `false` | Set `true` on EC2 to emit live CloudWatch metrics |
| `SECRET_KEY` | *(random)* | Flask session secret (set a strong random string in production) |

---

## 12. Amazon EC2 Deployment Steps

1. **Launch EC2:** Ubuntu 24.04 LTS (`t3.small` or `t3.micro`), enable **IMDSv2**, and attach IAM role `CaptureMomentsEC2Role`.
2. **Security Group:** Allow inbound TCP `22` (your IP only), `80` (HTTP), and `443` (HTTPS). Keep port `5000` internal to Nginx.
3. **Install system packages & clone repo:**

   ```bash
   sudo apt-get update && sudo apt-get install -y python3-venv python3-pip nginx git
   git clone <your-repo-url> /opt/capturemoments
   cd /opt/capturemoments
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```

4. **Configure non-secret environment file** `/etc/capturemoments.env`:

   ```env
   STORAGE_MODE=aws
   AWS_REGION=ap-south-1
   SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:<ACCOUNT_ID>:CaptureMoments-Booking-Notifications
   ENABLE_CLOUDWATCH_METRICS=true
   SECRET_KEY=<generate-via-openssl-rand-hex-32>
   ```

5. **Create systemd service** `/etc/systemd/system/capturemoments.service`:

   ```ini
   [Unit]
   Description=CaptureMoments Gunicorn Application
   After=network.target

   [Service]
   User=www-data
   Group=www-data
   WorkingDirectory=/opt/capturemoments
   EnvironmentFile=/etc/capturemoments.env
   ExecStart=/opt/capturemoments/.venv/bin/gunicorn --workers 3 --bind 127.0.0.1:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```

6. **Enable service and configure Nginx reverse proxy:**

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now capturemoments
   sudo systemctl restart nginx
   ```

7. **Verify health endpoint:**

   ```bash
   curl http://127.0.0.1:5000/api/health
   ```

---

## 13. Testing & Verification

```bash
# Quick health check
curl -s http://127.0.0.1:5000/api/health

# List photographers
curl -s http://127.0.0.1:5000/api/photographers

# Check platform metrics & active mode
curl -s http://127.0.0.1:5000/api/status
```

End-to-end checks covered in Local Demo Mode:

- Homepage, Directory, Photographer Detail, Bookings Console, Schedule Manager, SNS & Cloud Health, and Auth pages render HTTP 200 with CSS/JS/images.
- Searching, specialty filtering, and date filtering return accurate studios.
- Creating a booking locks the selected availability slot and writes two simulated SNS notification logs (client + photographer).
- Double-booking the same slot returns HTTP `409 Conflict`.
- Confirming, rescheduling, completing, and cancelling bookings update both booking status and underlying slot availability, emitting corresponding SNS alerts.
- Adding, blocking, and deleting availability slots persists across server restarts in `instance/demo_data.json`.
- Posting a review recalculates the photographer's aggregate rating automatically.
