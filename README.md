# DevOps Take-Home Assignment

**Galleri5 Technologies**


**Context:** Galleri5 is a creator economy platform serving enterprise clients like L'Oreal, HUL,shein, and AJIO. Our backend is FastAPI + MongoDB + Redis, currently running on GCP. We're planning a migration to Azure.

---

## The Platform

You'll be working with a simplified version of our platform — **3 services** that work together:

```
┌─────────────────┐       ┌────────────────────┐       ┌─────────────────┐
│   Creator API   │──────▶│  Analytics Service  │──────▶│     Worker      │
│   (FastAPI)     │       │  (FastAPI)          │       │   (Background)  │
│   Port 8000     │       │  Port 8001          │       │                 │
└────────┬────────┘       └─────────┬───────────┘       └────────┬────────┘
         │                          │                             │
         ▼                          ▼                             ▼
    ┌─────────┐               ┌─────────┐                  ┌─────────┐
    │ MongoDB │               │  Redis  │                  │  Redis  │
    │         │               │ (cache) │                  │ (queue) │
    └─────────┘               └─────────┘                  └─────────┘
```

- **Creator API** — Main API for managing creators and campaigns. Uses MongoDB for storage, Redis for caching, and calls Analytics Service for stats.
- **Analytics Service** — Receives events from Creator API, stores analytics data in Redis, pushes tasks to a worker queue.
- **Worker** — Background process that consumes events from Redis queue and does heavy processing (computing engagement scores, generating reports).

---

## Application Code

The application code is provided below. **Do not modify the app logic** — your job is everything around it (containerization, infrastructure, deployment, monitoring).

### Service 1: Creator API (`creator-api/main.py`)

```python
"""
Galleri5 Creator API — Main service
Handles creator CRUD and campaign management.
Talks to MongoDB for storage, Redis for caching, and Analytics Service for stats.
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel
from typing import Optional
import os
import time
import httpx
import json
import logging

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("creator-api")

app = FastAPI(title="Galleri5 Creator API", version="1.0.0")

# --- Config ---
MONGO_URI = os.getenv("MONGODB_URI", "mongodb://mongo:27017")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
ANALYTICS_SERVICE_URL = os.getenv("ANALYTICS_SERVICE_URL", "http://analytics-service:8001")
API_SECRET = os.getenv("API_SECRET", "")
ENVIRONMENT = os.getenv("ENVIRONMENT", "development")

try:
    from motor.motor_asyncio import AsyncIOMotorClient
    mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    db = mongo_client.galleri5
    MONGO_AVAILABLE = True
except ImportError:
    mongo_client = None
    db = None
    MONGO_AVAILABLE = False
    logger.warning("motor not installed — MongoDB features disabled")

try:
    import redis as redis_lib
    redis_client = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=3)
    REDIS_AVAILABLE = True
except ImportError:
    redis_client = None
    REDIS_AVAILABLE = False
    logger.warning("redis not installed — caching disabled")

# --- In-memory data ---
CREATORS_DATA = {
    "c001": {"id": "c001", "name": "Priya Sharma", "platform": "instagram", "followers": 125000, "category": "fashion", "engagement_rate": 3.2},
    "c002": {"id": "c002", "name": "Rohan Mehta", "platform": "youtube", "followers": 890000, "category": "tech", "engagement_rate": 4.1},
    "c003": {"id": "c003", "name": "Ananya Reddy", "platform": "instagram", "followers": 45000, "category": "beauty", "engagement_rate": 5.8},
    "c004": {"id": "c004", "name": "Vikram Das", "platform": "youtube", "followers": 2100000, "category": "gaming", "engagement_rate": 2.9},
    "c005": {"id": "c005", "name": "Meera Joshi", "platform": "instagram", "followers": 310000, "category": "food", "engagement_rate": 4.5},
}

CAMPAIGNS_DATA = {
    "camp01": {"id": "camp01", "client": "L'Oreal", "name": "Summer Beauty 2025", "status": "active", "budget": 500000, "creators": ["c001", "c003"]},
    "camp02": {"id": "camp02", "client": "HUL", "name": "Social Trends Q1", "status": "active", "budget": 750000, "creators": ["c002", "c005"]},
    "camp03": {"id": "camp03", "client": "AJIO", "name": "Fashion Forward", "status": "completed", "budget": 300000, "creators": ["c001", "c004"]},
}

START_TIME = time.time()

class CreatorCreate(BaseModel):
    name: str
    platform: str
    followers: int
    category: str
    engagement_rate: float = 0.0

class CampaignCreate(BaseModel):
    client: str
    name: str
    budget: float
    creator_ids: list[str]

def cache_get(key: str):
    if not REDIS_AVAILABLE or not redis_client:
        return None
    try:
        val = redis_client.get(key)
        return json.loads(val) if val else None
    except Exception as e:
        logger.warning(f"Redis GET failed: {e}")
        return None

def cache_set(key: str, value: dict, ttl: int = 300):
    if not REDIS_AVAILABLE or not redis_client:
        return
    try:
        redis_client.setex(key, ttl, json.dumps(value))
    except Exception as e:
        logger.warning(f"Redis SET failed: {e}")

async def notify_analytics(event_type: str, data: dict):
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            await client.post(
                f"{ANALYTICS_SERVICE_URL}/events",
                json={"event_type": event_type, "data": data, "timestamp": time.time()}
            )
    except Exception as e:
        logger.warning(f"Analytics notification failed: {e}")

@app.get("/health")
async def health():
    checks = {
        "status": "healthy",
        "version": os.getenv("APP_VERSION", "1.0.0"),
        "environment": ENVIRONMENT,
        "uptime_seconds": round(time.time() - START_TIME, 2),
    }
    if MONGO_AVAILABLE and mongo_client:
        try:
            await mongo_client.admin.command("ping")
            checks["mongodb"] = "connected"
        except Exception:
            checks["mongodb"] = "disconnected"
            checks["status"] = "degraded"
    else:
        checks["mongodb"] = "not_configured"
    if REDIS_AVAILABLE and redis_client:
        try:
            redis_client.ping()
            checks["redis"] = "connected"
        except Exception:
            checks["redis"] = "disconnected"
            checks["status"] = "degraded"
    else:
        checks["redis"] = "not_configured"
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            resp = await client.get(f"{ANALYTICS_SERVICE_URL}/health")
            checks["analytics_service"] = "connected" if resp.status_code == 200 else "unhealthy"
    except Exception:
        checks["analytics_service"] = "disconnected"
    return checks

@app.get("/creators")
async def list_creators(platform: Optional[str] = None, category: Optional[str] = None, min_followers: Optional[int] = None):
    cache_key = f"creators:{platform}:{category}:{min_followers}"
    cached = cache_get(cache_key)
    if cached:
        logger.info(f"Cache HIT: {cache_key}")
        return cached
    results = list(CREATORS_DATA.values())
    if platform:
        results = [c for c in results if c["platform"] == platform.lower()]
    if category:
        results = [c for c in results if c["category"] == category.lower()]
    if min_followers:
        results = [c for c in results if c["followers"] >= min_followers]
    response = {"creators": results, "count": len(results), "cached": False}
    cache_set(cache_key, response, ttl=120)
    return response

@app.get("/creators/{creator_id}")
async def get_creator(creator_id: str):
    cached = cache_get(f"creator:{creator_id}")
    if cached:
        return cached
    if creator_id not in CREATORS_DATA:
        raise HTTPException(status_code=404, detail=f"Creator {creator_id} not found")
    creator = CREATORS_DATA[creator_id]
    cache_set(f"creator:{creator_id}", creator, ttl=300)
    return creator

@app.post("/creators")
async def create_creator(creator: CreatorCreate, background_tasks: BackgroundTasks):
    creator_id = f"c{len(CREATORS_DATA) + 1:03d}"
    new_creator = {"id": creator_id, **creator.dict()}
    CREATORS_DATA[creator_id] = new_creator
    background_tasks.add_task(notify_analytics, "creator_added", new_creator)
    logger.info(f"Created creator: {creator_id} — {creator.name}")
    return new_creator

@app.get("/campaigns")
async def list_campaigns(status: Optional[str] = None, client: Optional[str] = None):
    results = list(CAMPAIGNS_DATA.values())
    if status:
        results = [c for c in results if c["status"] == status.lower()]
    if client:
        results = [c for c in results if c["client"].lower() == client.lower()]
    return {"campaigns": results, "count": len(results)}

@app.get("/campaigns/{campaign_id}")
async def get_campaign(campaign_id: str):
    if campaign_id not in CAMPAIGNS_DATA:
        raise HTTPException(status_code=404, detail=f"Campaign {campaign_id} not found")
    campaign = CAMPAIGNS_DATA[campaign_id].copy()
    campaign["creator_details"] = [CREATORS_DATA[cid] for cid in campaign["creators"] if cid in CREATORS_DATA]
    return campaign

@app.post("/campaigns")
async def create_campaign(campaign: CampaignCreate, background_tasks: BackgroundTasks):
    invalid = [cid for cid in campaign.creator_ids if cid not in CREATORS_DATA]
    if invalid:
        raise HTTPException(status_code=400, detail=f"Invalid creator IDs: {invalid}")
    campaign_id = f"camp{len(CAMPAIGNS_DATA) + 1:02d}"
    new_campaign = {"id": campaign_id, "client": campaign.client, "name": campaign.name, "status": "active", "budget": campaign.budget, "creators": campaign.creator_ids}
    CAMPAIGNS_DATA[campaign_id] = new_campaign
    background_tasks.add_task(notify_analytics, "campaign_created", new_campaign)
    logger.info(f"Created campaign: {campaign_id} — {campaign.name} for {campaign.client}")
    return new_campaign

@app.get("/analytics/summary")
async def analytics_summary():
    cached = cache_get("analytics:summary")
    if cached:
        return cached
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(f"{ANALYTICS_SERVICE_URL}/summary")
            if resp.status_code == 200:
                data = resp.json()
                cache_set("analytics:summary", data, ttl=60)
                return data
    except Exception as e:
        logger.error(f"Analytics service unavailable: {e}")
    total = len(CREATORS_DATA)
    total_followers = sum(c["followers"] for c in CREATORS_DATA.values())
    return {"source": "local_fallback", "total_creators": total, "total_followers": total_followers, "avg_followers": total_followers // total if total > 0 else 0, "active_campaigns": len([c for c in CAMPAIGNS_DATA.values() if c["status"] == "active"])}
```

**Requirements (`creator-api/requirements.txt`):**
```
fastapi==0.115.0
uvicorn[standard]==0.30.0
pydantic==2.9.0
httpx==0.27.0
motor==3.6.0
redis==5.1.0
```

---

### Service 2: Analytics Service (`analytics-service/main.py`)

```python
"""
Galleri5 Analytics Service
Receives events from Creator API, computes aggregations.
Stores event data in Redis and serves analytics endpoints.
"""

from fastapi import FastAPI
from typing import Optional
import os
import time
import json
import logging

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("analytics-service")

app = FastAPI(title="Galleri5 Analytics Service", version="1.0.0")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
ENVIRONMENT = os.getenv("ENVIRONMENT", "development")

try:
    import redis as redis_lib
    redis_client = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=3)
    REDIS_AVAILABLE = True
except ImportError:
    redis_client = None
    REDIS_AVAILABLE = False

START_TIME = time.time()
event_counters = {"creator_added": 0, "campaign_created": 0, "total_events": 0}
recent_events = []

@app.get("/health")
def health():
    checks = {"status": "healthy", "service": "analytics", "version": os.getenv("APP_VERSION", "1.0.0"), "environment": ENVIRONMENT, "uptime_seconds": round(time.time() - START_TIME, 2)}
    if REDIS_AVAILABLE and redis_client:
        try:
            redis_client.ping()
            checks["redis"] = "connected"
        except Exception:
            checks["redis"] = "disconnected"
            checks["status"] = "degraded"
    else:
        checks["redis"] = "not_configured"
    return checks

@app.post("/events")
async def ingest_event(event: dict):
    event_type = event.get("event_type", "unknown")
    timestamp = event.get("timestamp", time.time())
    logger.info(f"Event received: {event_type}")
    event_counters["total_events"] += 1
    event_counters[event_type] = event_counters.get(event_type, 0) + 1
    if REDIS_AVAILABLE and redis_client:
        try:
            redis_client.incr(f"analytics:count:{event_type}")
            redis_client.incr("analytics:count:total")
            redis_client.lpush("analytics:recent_events", json.dumps({"event_type": event_type, "timestamp": timestamp, "data_summary": str(event.get("data", {}))[:200]}))
            redis_client.ltrim("analytics:recent_events", 0, 99)
            redis_client.lpush("analytics:worker_queue", json.dumps(event))
        except Exception as e:
            logger.warning(f"Redis write failed: {e}")
    recent_events.append({"event_type": event_type, "timestamp": timestamp})
    if len(recent_events) > 100:
        recent_events.pop(0)
    return {"status": "accepted", "event_type": event_type}

@app.get("/summary")
async def get_summary():
    if REDIS_AVAILABLE and redis_client:
        try:
            return {"source": "redis", "total_events": int(redis_client.get("analytics:count:total") or 0), "creators_added": int(redis_client.get("analytics:count:creator_added") or 0), "campaigns_created": int(redis_client.get("analytics:count:campaign_created") or 0)}
        except Exception:
            pass
    return {"source": "memory", **event_counters}

@app.get("/events/recent")
async def get_recent_events(limit: int = 20):
    if REDIS_AVAILABLE and redis_client:
        try:
            events = redis_client.lrange("analytics:recent_events", 0, limit - 1)
            return {"events": [json.loads(e) for e in events], "source": "redis"}
        except Exception:
            pass
    return {"events": recent_events[-limit:], "source": "memory"}

@app.get("/queue/size")
async def get_queue_size():
    if REDIS_AVAILABLE and redis_client:
        try:
            return {"queue_size": redis_client.llen("analytics:worker_queue"), "queue_name": "analytics:worker_queue"}
        except Exception:
            return {"queue_size": -1, "error": "redis_unavailable"}
    return {"queue_size": -1, "error": "redis_not_configured"}
```

**Requirements (`analytics-service/requirements.txt`):**
```
fastapi==0.115.0
uvicorn[standard]==0.30.0
redis==5.1.0
```

---

### Service 3: Worker (`worker/main.py`)

```python
"""
Galleri5 Analytics Worker
Background worker that processes events from Redis queue.
"""

import os
import time
import json
import signal
import logging

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("analytics-worker")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
QUEUE_NAME = "analytics:worker_queue"
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "2"))

shutdown = False

def handle_signal(signum, frame):
    global shutdown
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    shutdown = True

signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)

def process_event(event: dict):
    event_type = event.get("event_type", "unknown")
    data = event.get("data", {})
    logger.info(f"Processing event: {event_type}")
    if event_type == "creator_added":
        name = data.get("name", "unknown")
        followers = data.get("followers", 0)
        engagement = data.get("engagement_rate", 0)
        score = (followers * engagement) / 100
        logger.info(f"Computed score for {name}: {score:.0f}")
        time.sleep(1)
    elif event_type == "campaign_created":
        client = data.get("client", "unknown")
        budget = data.get("budget", 0)
        creator_count = len(data.get("creators", []))
        logger.info(f"Campaign for {client}: budget {budget}, {creator_count} creators")
        time.sleep(2)
    else:
        logger.warning(f"Unknown event type: {event_type}")
        time.sleep(0.5)
    try:
        redis_client.incr(f"worker:processed:{event_type}")
        redis_client.incr("worker:processed:total")
    except Exception as e:
        logger.warning(f"Failed to update processed count: {e}")

def main():
    global redis_client
    import redis as redis_lib
    redis_client = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=5)
    retries = 0
    while retries < 30:
        try:
            redis_client.ping()
            logger.info("Connected to Redis")
            break
        except Exception:
            retries += 1
            logger.info(f"Waiting for Redis... (attempt {retries}/30)")
            time.sleep(2)
    else:
        logger.error("Could not connect to Redis after 30 attempts")
        return
    logger.info(f"Worker started. Polling queue: {QUEUE_NAME}")
    while not shutdown:
        try:
            result = redis_client.brpop(QUEUE_NAME, timeout=5)
            if result:
                _, raw = result
                event = json.loads(raw)
                process_event(event)
            else:
                logger.debug("Queue empty, waiting...")
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in queue: {e}")
        except Exception as e:
            logger.error(f"Worker error: {e}")
            time.sleep(POLL_INTERVAL)
    logger.info("Worker shutdown complete")

if __name__ == "__main__":
    main()
```

**Requirements (`worker/requirements.txt`):**
```
redis==5.1.0
```

---

### Starting docker-compose.yml

This is a dev-quality compose file left by a developer. It works... sometimes. **It needs production hardening.**

```yaml
version: "3.8"

services:
  creator-api:
    build: ./creator-api
    ports:
      - "8000:8000"
    environment:
      - ENVIRONMENT=development
      - MONGODB_URI=mongodb://mongo:27017
      - REDIS_HOST=redis
      - ANALYTICS_SERVICE_URL=http://analytics-service:8001
      - API_SECRET=supersecretkey123
    depends_on:
      - mongo
      - redis

  analytics-service:
    build: ./analytics-service
    ports:
      - "8001:8001"
    environment:
      - ENVIRONMENT=development
      - REDIS_HOST=redis
      - API_SECRET=supersecretkey123

  worker:
    build: ./worker
    environment:
      - REDIS_HOST=redis

  mongo:
    image: mongo:7
    ports:
      - "27017:27017"
    # no auth, no volume — data lost on restart

  redis:
    image: redis:7
    ports:
      - "6379:6379"
    # no password, no persistence

  # nginx not configured — services exposed directly
```

---

### Starting Dockerfiles

Each service has the same basic Dockerfile. **These need production hardening.**

```dockerfile
# creator-api/Dockerfile and analytics-service/Dockerfile
FROM python:3.11
WORKDIR /app
COPY . .
RUN pip install -r requirements.txt
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
# Note: analytics-service should use port 8001
```

```dockerfile
# worker/Dockerfile
FROM python:3.11
WORKDIR /app
COPY . .
RUN pip install -r requirements.txt
CMD ["python", "main.py"]
```

---

### Smoke Test Script (`scripts/test.sh`)

```bash
#!/bin/bash
set -e

BASE_URL="${1:-http://localhost:8000}"
ANALYTICS_URL="${2:-http://localhost:8001}"
PASS=0
FAIL=0

check() {
    local desc="$1"
    local url="$2"
    local expected_code="${3:-200}"
    response=$(curl -s -o /dev/null -w "%{http_code}" "$url" 2>/dev/null || echo "000")
    if [ "$response" = "$expected_code" ]; then
        echo "PASS: $desc (HTTP $response)"
        PASS=$((PASS + 1))
    else
        echo "FAIL: $desc (expected $expected_code, got $response)"
        FAIL=$((FAIL + 1))
    fi
}

echo "=========================================="
echo "  Galleri5 Platform Smoke Test"
echo "=========================================="
echo ""
echo "--- Creator API ---"
check "Health check" "$BASE_URL/health"
check "List creators" "$BASE_URL/creators"
check "Get creator by ID" "$BASE_URL/creators/c001"
check "Filter by platform" "$BASE_URL/creators?platform=instagram"
check "Invalid creator 404" "$BASE_URL/creators/invalid" 404
check "List campaigns" "$BASE_URL/campaigns"
check "Get campaign" "$BASE_URL/campaigns/camp01"
check "Analytics summary" "$BASE_URL/analytics/summary"

echo ""
echo "--- Analytics Service ---"
check "Analytics health" "$ANALYTICS_URL/health"
check "Analytics summary" "$ANALYTICS_URL/summary"
check "Recent events" "$ANALYTICS_URL/events/recent"
check "Queue size" "$ANALYTICS_URL/queue/size"

echo ""
echo "--- Create Operations ---"
code=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/creators" \
    -H "Content-Type: application/json" \
    -d '{"name":"Test Creator","platform":"instagram","followers":50000,"category":"fashion","engagement_rate":3.5}')
if [ "$code" = "200" ]; then echo "PASS: Create creator"; PASS=$((PASS+1)); else echo "FAIL: Create creator (got $code)"; FAIL=$((FAIL+1)); fi

code=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/campaigns" \
    -H "Content-Type: application/json" \
    -d '{"client":"TestCorp","name":"Test Campaign","budget":100000,"creator_ids":["c001","c002"]}')
if [ "$code" = "200" ]; then echo "PASS: Create campaign"; PASS=$((PASS+1)); else echo "FAIL: Create campaign (got $code)"; FAIL=$((FAIL+1)); fi

echo ""
echo "Waiting 5s for worker to process..."
sleep 5
check "Analytics updated" "$ANALYTICS_URL/summary"

echo ""
echo "=========================================="
echo "  Results: $PASS passed, $FAIL failed"
echo "=========================================="
[ "$FAIL" -gt 0 ] && exit 1
```

---

## Your Task

Your job is to take this from "developer's laptop" to "production-ready deployment."

### Step 1 — Set Up & Fix (Required)

1. Create the project structure with all the code above
2. Make the existing setup production-worthy:
   - **Dockerfiles**: Optimize all 3 (multi-stage builds, small images, non-root users, proper layering)
   - **docker-compose.yml**: Fix the security and reliability issues:
     - MongoDB should have authentication and persistent volume
     - Redis should have a password and persistence
     - Secrets should NOT be hardcoded
     - Services should have health checks, restart policies, and resource limits
     - Add NGINX as reverse proxy in front of Creator API
   - **Networking**: Only NGINX should be exposed to the host. Other services should be internal only.

3. Verify everything works: `bash scripts/test.sh`

### Step 2 — Infrastructure as Code (Required)

Write **Terraform** code to provision cloud infrastructure for this platform.

We prefer **Azure** (since we're migrating to Azure), but GCP or AWS is acceptable.

Infrastructure should include:
- Container runtime (AKS / Cloud Run / ECS — your choice, justify it)
- Container registry
- Managed Redis
- Secrets management
- Networking (VNet/VPC, subnets, security rules)
- Logging configuration

You don't need to `terraform apply` — we'll review the code quality and design decisions.

### Step 3 — Kubernetes Manifests (Required if you chose K8s in Step 2)

Write Kubernetes manifests to deploy all 3 services:

- Deployments with health checks, resource limits, and proper env config
- Services (ClusterIP for internal, Ingress for external)
- HPA for Creator API (scale on CPU)
- Secrets (not hardcoded)
- Worker scaling strategy (mention KEDA if you know it)

If you chose serverless (Cloud Run / ECS Fargate), write the equivalent config.

### Step 4 — CI/CD Pipeline (Required)

Create a **GitHub Actions** pipeline:

**On Pull Request:**
- Lint Python code
- Build all 3 images
- Run smoke test against docker-compose

**On Push to main:**
- Build and tag images (Git SHA, not `latest`)
- Push to container registry
- Deploy

### Step 5 — Observability (Required)

At minimum:
- Structured logging across all services
- Health checks wired into infrastructure
- Basic monitoring setup

Bonus: metrics, alert rules, dashboards

### Step 6 — Documentation (Required)

Provide a `SOLUTION.md` explaining:
- Architecture overview (diagram preferred)
- Why you chose specific tools and configurations
- Security improvements you made
- How services communicate and what happens if one goes down
- How you would scale this for 10x traffic
- What you'd do differently with more time
- Estimated monthly cloud costs
- Time spent on each step

---

## Bonus (Optional)

- Auto-scaling configuration (HPA, KEDA)
- Rollback strategy
- Network policies
- Rate limiting (NGINX or app level)
- Container security scanning in CI/CD (Trivy)
- Helm chart
- Load testing script

---


---

## Getting Started

```bash
# Create the project structure from the code above
mkdir -p galleri5-devops-task/{creator-api,analytics-service,worker,scripts}
# Copy each service's code, requirements.txt, and Dockerfile
# Copy docker-compose.yml and test.sh
# Then:
docker compose up --build
bash scripts/test.sh
# Now make it better.
```

---

## Submission

Push a private GitHub repository containing:

### Required
- Fixed Dockerfiles (all 3 services)
- Fixed docker-compose.yml (with NGINX, secrets, volumes, health checks)
- NGINX configuration
- Terraform code (terraform/ directory)
- Kubernetes manifests or equivalent deployment config (k8s/ directory)
- CI/CD pipeline (.github/workflows/)
- Smoke test passing (scripts/test.sh should work with your setup)
- SOLUTION.md with your architecture decisions

### Optional (Bonus)
- Monitoring setup (Prometheus/Grafana config)
- Helm chart
- Network policies
- Load testing script
- Architecture diagram

### Steps
1. Create a private GitHub repository
2. Add sandeep.mannepalli@galleri5.com as a collaborator
3. Share the repo link to sandeep.mannepalli@galleri5.com



---

## Questions?

If anything is unclear, email us (sandeep.mannepalli@galleri5.com)

Good luck!
