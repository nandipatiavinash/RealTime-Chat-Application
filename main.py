from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import create_engine, or_, and_
from sqlalchemy.orm import sessionmaker, Session
from typing import Dict
from fastapi.security import OAuth2PasswordRequestForm
from datetime import timedelta, datetime
from models import Base, User, Message
from auth import verify_token, hash_password, verify_password, create_access_token

DATABASE_URL = "sqlite:///./chat.db"

engine = create_engine(
    DATABASE_URL, connect_args={"check_same_thread": False}
)
SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)
Base.metadata.create_all(bind=engine)

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")


# ---------------- DB Dependency ----------------

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ---------------- Connection Manager ----------------
class ConnectionManager:
    def __init__(self):
        self.active: Dict[int, WebSocket] = {}

    async def connect(self, user_id: int, ws: WebSocket):
        await ws.accept()
        self.active[user_id] = ws

    def disconnect(self, user_id: int):
        self.active.pop(user_id, None)

    def is_connected(self, user_id: int) -> bool:
        return user_id in self.active

    async def send(self, user_id: int, data: dict):
        ws = self.active.get(user_id)
        if ws:
            try:
                await ws.send_json(data)
            except WebSocketDisconnect:
                self.disconnect(user_id)

    async def broadcast(self, data: dict):
        dead = []
        for uid, ws in self.active.items():
            try:
                await ws.send_json(data)
            except WebSocketDisconnect:
                dead.append(uid)

        # cleanup dead sockets
        for uid in dead:
            self.disconnect(uid)

    def get_online_ids(self):
        return list(self.active.keys())

manager = ConnectionManager()


# ---------------- Auth APIs ----------------

@app.post("/signup")
def signup(username: str, password: str, db: Session = Depends(get_db)):
    if db.query(User).filter(User.username == username).first():
        raise HTTPException(400, "Username already exists")

    user = User(username=username, password_hash=hash_password(password))
    db.add(user)
    db.commit()
    return {"status": "ok"}


@app.post("/login")
def login(form: OAuth2PasswordRequestForm = Depends(),
          db: Session = Depends(get_db)):
    user = db.query(User).filter(User.username == form.username).first()

    if not user or not verify_password(form.password, user.password_hash):
        raise HTTPException(status_code=401, detail="Invalid credentials")

    expires = timedelta(minutes=60)
    token = create_access_token({"sub": str(user.id)}, expires)

    return {
        "access_token": token,
        "expires_in": int(expires.total_seconds())
    }



# ---------------- Chat APIs ----------------

@app.get("/conversations")
def conversations(token: str, db: Session = Depends(get_db)):
    payload = verify_token(token)
    if not payload:
        raise HTTPException(401, "Invalid token")

    uid = int(payload["sub"])
    msgs = db.query(Message).filter(
        or_(Message.sender == uid, Message.receiver == uid)
    ).all()

    users = set()
    for m in msgs:
        users.add(m.sender if m.sender != uid else m.receiver)

    result = []
    for u in users:
        user = db.query(User).get(u)
        if user:
            result.append(user.username)
    return result


@app.get("/messages/{username}")
def history(username: str, token: str, db: Session = Depends(get_db)):
    payload = verify_token(token)
    if not payload:
        raise HTTPException(401, "Invalid token")

    uid = int(payload["sub"])
    other = db.query(User).filter(User.username == username).first()
    if not other:
        return []

    msgs = db.query(Message).filter(
        or_(
            and_(Message.sender == uid, Message.receiver == other.id),
            and_(Message.sender == other.id, Message.receiver == uid),
        )
    ).order_by(Message.timestamp).all()

    return [{
        "id": m.id,
        "from": db.query(User).get(m.sender).username,
        "content": m.content,
        "timestamp": m.timestamp.isoformat() + "Z",
        "delivered": getattr(m, "delivered", False),
        "seen": getattr(m, "seen", False)
    } for m in msgs]
    
@app.get("/last_seen/{username}")
def last_seen(username: str, db: Session = Depends(get_db)):
    u = db.query(User).filter(User.username == username).first()
    if not u: return {}
    return {"last_seen": u.last_seen.isoformat() + "Z"}

@app.get("/online")
def get_online(token: str, db: Session = Depends(get_db)):
    payload = verify_token(token)
    if not payload:
        raise HTTPException(401, "Invalid token")

    users = []
    for uid in manager.get_online_ids():
        u = db.query(User).get(uid)
        if u:
            users.append(u.username)

    return users
# ---------------- WebSocket ----------------
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    token = ws.query_params.get("token")
    claims = verify_token(token) if token else None
    if not claims:
        await ws.close()
        return

    user_id = int(claims["sub"])
    db: Session = SessionLocal()

    await manager.connect(user_id, ws)

    # notify everyone online list changed
    await manager.broadcast({"type": "online"})

    try:
        while True:
            data = await ws.receive_json()
            etype = data.get("type")

            if etype == "message":
                to_username = data.get("to")
                text = data.get("message")
                if not to_username or not text:
                    continue

                receiver = db.query(User).filter(User.username == to_username).first()
                if not receiver:
                    continue

                msg = Message(sender=user_id, receiver=receiver.id, content=text)
                db.add(msg)
                db.commit()
                db.refresh(msg)

                sender_name = db.query(User).get(user_id).username

                payload = {
                    "type": "message",
                    "from": sender_name,
                    "message": text,
                    "id": msg.id,
                    "timestamp": msg.timestamp.isoformat() + "Z"
                }

                # send once to both sides
                await manager.send(receiver.id, payload)
                await manager.send(user_id, payload)

            elif etype == "typing":
                to_username = data.get("to")
                receiver = db.query(User).filter(User.username == to_username).first()
                if receiver:
                    sender_name = db.query(User).get(user_id).username
                    await manager.send(receiver.id, {
                        "type": "typing",
                        "from": sender_name
                    })

            elif etype == "seen":
                to_username = data.get("to")
                receiver = db.query(User).filter(User.username == to_username).first()
                if receiver:
                    unseen = db.query(Message).filter(
                        Message.sender == receiver.id,
                        Message.receiver == user_id,
                        Message.seen == False
                    ).all()
                    for m in unseen:
                        m.seen = True
                    db.commit()

                    sender_name = db.query(User).get(user_id).username
                    await manager.send(receiver.id, {
                        "type": "seen",
                        "from": sender_name
                    })

    except WebSocketDisconnect:
        user = db.query(User).get(user_id)
        if user:
            user.last_seen = datetime.utcnow()
            db.commit()

        manager.disconnect(user_id)
        await manager.broadcast({"type": "online"})
        db.close()