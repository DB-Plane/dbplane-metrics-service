import os
import time
import asyncio
import docker
import threading
from fastapi import FastAPI, HTTPException
from typing import List, Dict, Any, Optional
from pydantic import BaseModel
from collections import deque

app = FastAPI(title="DBPlane Metrics Service")

# In-memory metrics buffer: {instance_id: deque([metrics])}
# Each metric is a dict: {"timestamp": ..., "cpu_p": ..., "mem_bytes": ..., "mem_p": ...}
METRICS_CACHE: Dict[str, deque] = {}
BUFFER_SIZE = 60 # Store last 60 snapshots (e.g., 1 hour if polled every minute)

class MetricSnapshot(BaseModel):
    timestamp: float
    cpu_percent: float
    memory_usage_bytes: int
    memory_limit_bytes: int
    memory_percent: float

def get_docker_client():
    try:
        return docker.from_env()
    except Exception as e:
        print(f"Error connecting to Docker: {e}")
        return None

def calculate_cpu_percent(stats):
    cpu_delta = stats['cpu_stats']['cpu_usage']['total_usage'] - \
                 stats['precpu_stats']['cpu_usage']['total_usage']
    system_delta = stats['cpu_stats']['system_cpu_usage'] - \
                    stats['precpu_stats']['system_cpu_usage']
    
    if system_delta > 0.0 and cpu_delta > 0.0:
        return (cpu_delta / system_delta) * len(stats['cpu_stats']['cpu_usage']['percpu_usage']) * 100.0
    return 0.0

async def collect_metrics():
    client = get_docker_client()
    if not client:
        return

    while True:
        try:
            containers = client.containers.list(filters={"label": "com.dbplane.managed=true"})
            for container in containers:
                instance_id = container.id[:12]
                try:
                    stats = container.stats(stream=False)
                    
                    cpu_p = calculate_cpu_percent(stats)
                    mem_usage = stats['memory_stats']['usage']
                    mem_limit = stats['memory_stats']['limit']
                    mem_p = (mem_usage / mem_limit) * 100.0 if mem_limit > 0 else 0.0
                    
                    snapshot = {
                        "timestamp": time.time(),
                        "cpu_percent": round(cpu_p, 2),
                        "memory_usage_bytes": mem_usage,
                        "memory_limit_bytes": mem_limit,
                        "memory_percent": round(mem_p, 2)
                    }
                    
                    if instance_id not in METRICS_CACHE:
                        METRICS_CACHE[instance_id] = deque(maxlen=BUFFER_SIZE)
                    
                    METRICS_CACHE[instance_id].append(snapshot)
                except Exception as e:
                    print(f"Error getting stats for {instance_id}: {e}")
            
        except Exception as e:
            print(f"Metrics collection error: {e}")
        
        await asyncio.sleep(60) # Poll every 60 seconds

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(collect_metrics())

@app.get("/metrics/{instance_id}", response_model=List[MetricSnapshot])
async def get_metrics(instance_id: str):
    if instance_id not in METRICS_CACHE:
        return []
    return list(METRICS_CACHE[instance_id])

@app.get("/health")
async def health():
    return {"status": "healthy", "monitored_instances": len(METRICS_CACHE)}
