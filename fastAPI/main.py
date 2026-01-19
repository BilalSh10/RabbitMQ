from fastapi import FastAPI
import threading
from consumer import start_consumer

app = FastAPI()

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=start_consumer)
    thread.daemon = True
    thread.start()

@app.get("/")
def root():
    return {"status": "FastAPI is running"}
