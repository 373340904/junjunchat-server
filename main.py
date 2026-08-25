"""
JunjunChat Server - 独立聊天服务端
FastAPI + SQLite + WebSocket
部署: Render (Docker)
"""
import os
import json
import time
import uuid
import secrets
import asyncio
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import declarative_base, relationship
from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, Text, select, update, delete, func
from passlib.context import CryptContext
from jose import jwt, JWTError

# ========== 配置 ==========
SECRET_KEY = os.environ.get("JWT_SECRET_KEY", secrets.token_urlsafe(64))
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.environ.get("ACCESS_TOKEN_EXPIRE_MINUTES", "10080"))
DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite+aiosqlite:///./junjunchat.db")

# 确保数据目录存在
if "sqlite" in DATABASE_URL:
    db_path = DATABASE_URL.replace("sqlite+aiosqlite:///", "")
    if db_path and "/" in db_path:
        os.makedirs(os.path.dirname(db_path), exist_ok=True)

engine = create_async_engine(DATABASE_URL, echo=False)
async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
Base = declarative_base()
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# ========== 数据模型 ==========
class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    username = Column(String(50), unique=True, index=True, nullable=False)
    nickname = Column(String(100), default="")
    hashed_password = Column(String(200), nullable=False)
    avatar = Column(String(10), default="")
    status = Column(String(20), default="offline")  # online/offline
    is_admin = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class FriendRequest(Base):
    __tablename__ = "friend_requests"
    id = Column(Integer, primary_key=True)
    sender_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    receiver_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    status = Column(String(20), default="pending")  # pending/accepted/rejected
    created_at = Column(DateTime, default=datetime.utcnow)

class Friendship(Base):
    __tablename__ = "friendships"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    friend_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class Conversation(Base):
    __tablename__ = "conversations"
    id = Column(Integer, primary_key=True)
    type = Column(String(20), default="direct")  # direct/group
    title = Column(String(200), default="")
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class ConversationMember(Base):
    __tablename__ = "conversation_members"
    id = Column(Integer, primary_key=True)
    conversation_id = Column(Integer, ForeignKey("conversations.id"), nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    joined_at = Column(DateTime, default=datetime.utcnow)

class Message(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True)
    conversation_id = Column(Integer, ForeignKey("conversations.id"), nullable=False, index=True)
    sender_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    content = Column(Text, default="")
    message_type = Column(String(20), default="text")
    created_at = Column(DateTime, default=datetime.utcnow)

class Bot(Base):
    __tablename__ = "bots"
    id = Column(Integer, primary_key=True)
    name = Column(String(100), nullable=False)
    description = Column(Text, default="")
    bot_key = Column(String(100), unique=True, index=True, nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    is_online = Column(Boolean, default=False)
    last_seen = Column(DateTime, default=datetime.utcnow)
    created_at = Column(DateTime, default=datetime.utcnow)

# ========== WebSocket 连接管理 ==========
class ConnectionManager:
    def __init__(self):
        self.user_connections: Dict[int, WebSocket] = {}
        self.bot_connections: Dict[str, WebSocket] = {}
        self.user_bot_map: Dict[int, str] = {}  # bot_user_id -> bot_key

    async def connect_user(self, user_id: int, ws: WebSocket):
        await ws.accept()
        self.user_connections[user_id] = ws

    def disconnect_user(self, user_id: int):
        self.user_connections.pop(user_id, None)

    async def connect_bot(self, bot_key: str, ws: WebSocket, bot_user_id: int):
        await ws.accept()
        self.bot_connections[bot_key] = ws
        self.user_bot_map[bot_user_id] = bot_key

    def disconnect_bot(self, bot_key: str):
        self.bot_connections.pop(bot_key, None)
        for uid, key in list(self.user_bot_map.items()):
            if key == bot_key:
                del self.user_bot_map[uid]

    async def send_to_user(self, user_id: int, data: dict):
        ws = self.user_connections.get(user_id)
        if ws:
            try:
                await ws.send_json(data)
                return True
            except:
                self.disconnect_user(user_id)
        return False

    async def send_to_bot(self, bot_key: str, data: dict):
        ws = self.bot_connections.get(bot_key)
        if ws:
            try:
                await ws.send_json(data)
                return True
            except:
                self.disconnect_bot(bot_key)
        return False

    async def broadcast_to_conversation(self, conv_id: int, data: dict, exclude_id: int = None):
        async with async_session() as session:
            result = await session.execute(
                select(ConversationMember.user_id).where(ConversationMember.conversation_id == conv_id)
            )
            member_ids = [row[0] for row in result.fetchall()]
        for uid in member_ids:
            if uid != exclude_id:
                await self.send_to_user(uid, data)
        # 检查是否有机器人在群里
        for uid in member_ids:
            bot_key = self.user_bot_map.get(uid)
            if bot_key and uid != exclude_id:
                await self.send_to_bot(bot_key, data)

manager = ConnectionManager()

# ========== 工具函数 ==========
def verify_password(plain, hashed):
    return pwd_context.verify(plain, hashed)

def get_password_hash(password):
    return pwd_context.hash(password)

def create_access_token(data: dict, expires_delta: timedelta = None):
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES))
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)

def user_to_dict(u: User):
    return {
        "id": u.id, "username": u.username, "nickname": u.nickname or u.username,
        "avatar": u.avatar, "status": u.status, "is_admin": u.is_admin,
        "created_at": u.created_at.isoformat() if u.created_at else None
    }

def bot_to_dict(b: Bot):
    return {
        "id": b.id, "name": b.name, "description": b.description,
        "bot_key": b.bot_key, "owner_id": b.owner_id, "is_online": b.is_online,
        "last_seen": b.last_seen.isoformat() if b.last_seen else None,
        "user_id": b.id + 1000000,  # 机器人虚拟用户ID
        "created_at": b.created_at.isoformat() if b.created_at else None
    }

async def get_current_user(authorization: str = Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Not authenticated")
    token = authorization.split(" ", 1)[1]
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        user_id = payload.get("sub")
        if user_id is None:
            raise HTTPException(status_code=401, detail="Invalid token")
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid token")
    async with async_session() as session:
        result = await session.execute(select(User).where(User.id == int(user_id)))
        user = result.scalar_one_or_none()
        if not user:
            raise HTTPException(status_code=401, detail="User not found")
        return user

async def get_bot_from_key(authorization: str = Header(None)):
    if not authorization or not authorization.startswith("Bot "):
        raise HTTPException(status_code=401, detail="Bot key required")
    key = authorization.split(" ", 1)[1]
    async with async_session() as session:
        result = await session.execute(select(Bot).where(Bot.bot_key == key))
        bot = result.scalar_one_or_none()
        if not bot:
            raise HTTPException(status_code=401, detail="Invalid bot key")
        return bot

# ========== Pydantic 模型 ==========
class RegisterReq(BaseModel):
    username: str
    password: str
    nickname: Optional[str] = ""

class LoginReq(BaseModel):
    username_or_email: str
    password: str
    remember_me: Optional[bool] = True

class SendMsgReq(BaseModel):
    content: str
    message_type: Optional[str] = "text"

class CreateGroupReq(BaseModel):
    title: str
    member_ids: Optional[List[int]] = []

class CreateDirectReq(BaseModel):
    user_id: int

class FriendReq(BaseModel):
    receiver_id: int

class CreateBotReq(BaseModel):
    name: str
    description: Optional[str] = ""
    is_public: Optional[bool] = False

class BotSendMsgReq(BaseModel):
    message: str

# ========== 应用初始化 ==========
@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield

app = FastAPI(title="JunjunChat API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_credentials=True,
    allow_methods=["*"], allow_headers=["*"],
)

# ========== 健康检查 ==========
@app.get("/health")
async def health():
    return {"status": "ok"}

# ========== 认证 ==========
@app.post("/api/v1/auth/register")
async def register(req: RegisterReq):
    username = req.username.strip().lower()
    if len(username) < 3 or len(username) > 50:
        raise HTTPException(400, "用户名长度3-50")
    if len(req.password) < 6:
        raise HTTPException(400, "密码至少6位")
    async with async_session() as session:
        result = await session.execute(select(User).where(User.username == username))
        if result.scalar_one_or_none():
            raise HTTPException(400, "用户名已被占用")
        user = User(
            username=username,
            nickname=req.nickname or username,
            hashed_password=get_password_hash(req.password),
            avatar=username[0].upper() if username else "?",
        )
        session.add(user)
        await session.commit()
        await session.refresh(user)
        token = create_access_token({"sub": str(user.id)})
        return {"access_token": token, "token_type": "bearer", "user": user_to_dict(user)}

@app.post("/api/v1/auth/login")
async def login(req: LoginReq):
    async with async_session() as session:
        result = await session.execute(
            select(User).where(User.username == req.username_or_email.strip().lower())
        )
        user = result.scalar_one_or_none()
        if not user or not verify_password(req.password, user.hashed_password):
            raise HTTPException(401, "用户名或密码错误")
        token = create_access_token({"sub": str(user.id)})
        return {"access_token": token, "token_type": "bearer", "user": user_to_dict(user)}

@app.get("/api/v1/auth/me")
async def me(user: User = Depends(get_current_user)):
    return user_to_dict(user)

# ========== 用户 ==========
@app.get("/api/v1/users/search")
async def search_users(q: str, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(User).where(User.username.contains(q.lower())).limit(20)
        )
        users = result.scalars().all()
        return [user_to_dict(u) for u in users if u.id != user.id]

@app.get("/api/v1/users/{user_id}")
async def get_user(user_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(select(User).where(User.id == user_id))
        u = result.scalar_one_or_none()
        if not u:
            raise HTTPException(404, "用户不存在")
        return user_to_dict(u)

# ========== 好友 ==========
@app.get("/api/v1/friends")
async def list_friends(user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Friendship.friend_id).where(Friendship.user_id == user.id)
        )
        friend_ids = [row[0] for row in result.fetchall()]
        if not friend_ids:
            return []
        result = await session.execute(select(User).where(User.id.in_(friend_ids)))
        friends = result.scalars().all()
        return [user_to_dict(f) for f in friends]

@app.post("/api/v1/friends/requests")
async def send_friend_request(req: FriendReq, user: User = Depends(get_current_user)):
    if req.receiver_id == user.id:
        raise HTTPException(400, "不能加自己为好友")
    async with async_session() as session:
        # 检查是否已经是好友
        result = await session.execute(
            select(Friendship).where(
                (Friendship.user_id == user.id) & (Friendship.friend_id == req.receiver_id)
            )
        )
        if result.scalar_one_or_none():
            raise HTTPException(400, "已经是好友了")
        # 检查是否已有待处理请求
        result = await session.execute(
            select(FriendRequest).where(
                (FriendRequest.sender_id == user.id) &
                (FriendRequest.receiver_id == req.receiver_id) &
                (FriendRequest.status == "pending")
            )
        )
        if result.scalar_one_or_none():
            raise HTTPException(400, "已发送过好友请求")
        fr = FriendRequest(sender_id=user.id, receiver_id=req.receiver_id)
        session.add(fr)
        await session.commit()
        return {"id": fr.id, "status": "pending"}

@app.get("/api/v1/friends/requests/incoming")
async def incoming_requests(user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(FriendRequest).where(
                (FriendRequest.receiver_id == user.id) & (FriendRequest.status == "pending")
            ).order_by(FriendRequest.created_at.desc())
        )
        reqs = result.scalars().all()
        output = []
        for r in reqs:
            result2 = await session.execute(select(User).where(User.id == r.sender_id))
            sender = result2.scalar_one_or_none()
            output.append({
                "id": r.id, "sender": user_to_dict(sender) if sender else None,
                "status": r.status, "created_at": r.created_at.isoformat()
            })
        return output

@app.post("/api/v1/friends/requests/{request_id}/accept")
async def accept_request(request_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(FriendRequest).where(
                (FriendRequest.id == request_id) & (FriendRequest.receiver_id == user.id)
            )
        )
        fr = result.scalar_one_or_none()
        if not fr:
            raise HTTPException(404, "请求不存在")
        fr.status = "accepted"
        # 双向好友
        session.add(Friendship(user_id=fr.sender_id, friend_id=user.id))
        session.add(Friendship(user_id=user.id, friend_id=fr.sender_id))
        await session.commit()
        return {"status": "accepted"}

@app.post("/api/v1/friends/requests/{request_id}/reject")
async def reject_request(request_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(FriendRequest).where(
                (FriendRequest.id == request_id) & (FriendRequest.receiver_id == user.id)
            )
        )
        fr = result.scalar_one_or_none()
        if not fr:
            raise HTTPException(404, "请求不存在")
        fr.status = "rejected"
        await session.commit()
        return {"status": "rejected"}

@app.delete("/api/v1/friends/{friend_id}")
async def delete_friend(friend_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        await session.execute(
            delete(Friendship).where(
                ((Friendship.user_id == user.id) & (Friendship.friend_id == friend_id)) |
                ((Friendship.user_id == friend_id) & (Friendship.friend_id == user.id))
            )
        )
        await session.commit()
        return {"status": "deleted"}

# ========== 会话 ==========
@app.get("/api/v1/conversations")
async def list_conversations(user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Conversation).join(
                ConversationMember,
                ConversationMember.conversation_id == Conversation.id
            ).where(ConversationMember.user_id == user.id).order_by(Conversation.created_at.desc())
        )
        convs = result.scalars().all()
        output = []
        for c in convs:
            # 最后一条消息
            msg_result = await session.execute(
                select(Message).where(Message.conversation_id == c.id).order_by(Message.id.desc()).limit(1)
            )
            last_msg = msg_result.scalar_one_or_none()
            # 群成员数
            count_result = await session.execute(
                select(func.count(ConversationMember.id)).where(ConversationMember.conversation_id == c.id)
            )
            member_count = count_result.scalar() or 0
            # 私聊标题
            title = c.title
            if c.type == "direct":
                member_result = await session.execute(
                    select(ConversationMember.user_id).where(ConversationMember.conversation_id == c.id)
                )
                member_ids = [row[0] for row in member_result.fetchall()]
                other_id = next((uid for uid in member_ids if uid != user.id), user.id)
                user_result = await session.execute(select(User).where(User.id == other_id))
                other = user_result.scalar_one_or_none()
                title = other.nickname if other else "未知用户"
            output.append({
                "id": c.id, "type": c.type, "title": title,
                "owner_id": c.owner_id, "member_count": member_count,
                "last_message": {
                    "content": last_msg.content if last_msg else "",
                    "sender_id": last_msg.sender_id if last_msg else None,
                    "created_at": last_msg.created_at.isoformat() if last_msg else None
                } if last_msg else None,
                "created_at": c.created_at.isoformat()
            })
        return output

@app.post("/api/v1/conversations/direct")
async def create_direct(req: CreateDirectReq, user: User = Depends(get_current_user)):
    async with async_session() as session:
        # 检查是否已有私聊
        result = await session.execute(
            select(Conversation.id).join(
                ConversationMember, ConversationMember.conversation_id == Conversation.id
            ).where(
                (Conversation.type == "direct") &
                (ConversationMember.user_id == user.id)
            )
        )
        conv_ids = [row[0] for row in result.fetchall()]
        for cid in conv_ids:
            member_result = await session.execute(
                select(ConversationMember.user_id).where(ConversationMember.conversation_id == cid)
            )
            members = [row[0] for row in member_result.fetchall()]
            if req.user_id in members and len(members) == 2:
                return {"id": cid, "type": "direct"}
        # 创建新私聊
        conv = Conversation(type="direct", title="")
        session.add(conv)
        await session.flush()
        session.add(ConversationMember(conversation_id=conv.id, user_id=user.id))
        session.add(ConversationMember(conversation_id=conv.id, user_id=req.user_id))
        await session.commit()
        await session.refresh(conv)
        return {"id": conv.id, "type": "direct"}

@app.post("/api/v1/conversations/groups")
async def create_group(req: CreateGroupReq, user: User = Depends(get_current_user)):
    async with async_session() as session:
        conv = Conversation(type="group", title=req.title, owner_id=user.id)
        session.add(conv)
        await session.flush()
        session.add(ConversationMember(conversation_id=conv.id, user_id=user.id))
        for mid in req.member_ids:
            session.add(ConversationMember(conversation_id=conv.id, user_id=mid))
        await session.commit()
        await session.refresh(conv)
        return {"id": conv.id, "type": "group", "title": conv.title}

@app.post("/api/v1/conversations/{conversation_id}/join")
async def join_group(conversation_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Conversation).where(
                (Conversation.id == conversation_id) & (Conversation.type == "group")
            )
        )
        conv = result.scalar_one_or_none()
        if not conv:
            raise HTTPException(404, "群聊不存在")
        # 检查是否已加入
        member_result = await session.execute(
            select(ConversationMember).where(
                (ConversationMember.conversation_id == conversation_id) &
                (ConversationMember.user_id == user.id)
            )
        )
        if member_result.scalar_one_or_none():
            return {"status": "already_joined"}
        session.add(ConversationMember(conversation_id=conversation_id, user_id=user.id))
        await session.commit()
        return {"status": "joined", "conversation_id": conversation_id}

@app.get("/api/v1/conversations/{conversation_id}/members")
async def list_members(conversation_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(ConversationMember.user_id).where(ConversationMember.conversation_id == conversation_id)
        )
        member_ids = [row[0] for row in result.fetchall()]
        if not member_ids:
            return []
        result = await session.execute(select(User).where(User.id.in_(member_ids)))
        users = result.scalars().all()
        return [user_to_dict(u) for u in users]

# ========== 消息 ==========
@app.get("/api/v1/conversations/{conversation_id}/messages")
async def get_messages(conversation_id: int, limit: int = 50, user: User = Depends(get_current_user)):
    async with async_session() as session:
        # 检查是否是成员
        member_result = await session.execute(
            select(ConversationMember).where(
                (ConversationMember.conversation_id == conversation_id) &
                (ConversationMember.user_id == user.id)
            )
        )
        if not member_result.scalar_one_or_none():
            raise HTTPException(403, "不是该会话成员")
        result = await session.execute(
            select(Message).where(Message.conversation_id == conversation_id)
            .order_by(Message.id.desc()).limit(limit)
        )
        msgs = list(reversed(result.scalars().all()))
        output = []
        for m in msgs:
            sender_result = await session.execute(select(User).where(User.id == m.sender_id))
            sender = sender_result.scalar_one_or_none()
            output.append({
                "id": m.id, "conversation_id": m.conversation_id,
                "sender_id": m.sender_id, "sender": user_to_dict(sender) if sender else None,
                "content": m.content, "message_type": m.message_type,
                "created_at": m.created_at.isoformat()
            })
        return output

@app.post("/api/v1/conversations/{conversation_id}/messages")
async def send_message(conversation_id: int, req: SendMsgReq, user: User = Depends(get_current_user)):
    async with async_session() as session:
        # 检查是否是成员
        member_result = await session.execute(
            select(ConversationMember).where(
                (ConversationMember.conversation_id == conversation_id) &
                (ConversationMember.user_id == user.id)
            )
        )
        if not member_result.scalar_one_or_none():
            raise HTTPException(403, "不是该会话成员")
        msg = Message(
            conversation_id=conversation_id, sender_id=user.id,
            content=req.content, message_type=req.message_type
        )
        session.add(msg)
        await session.commit()
        await session.refresh(msg)
        msg_data = {
            "id": msg.id, "conversation_id": msg.conversation_id,
            "sender_id": msg.sender_id, "sender": user_to_dict(user),
            "content": msg.content, "message_type": msg.message_type,
            "created_at": msg.created_at.isoformat()
        }
        # 广播
        await manager.broadcast_to_conversation(conversation_id, {
            "type": "message.created", "data": msg_data
        }, exclude_id=user.id)
        return msg_data

# ========== 机器人 ==========
@app.get("/api/v1/bots/mine")
async def list_my_bots(user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Bot).where(Bot.owner_id == user.id).order_by(Bot.id.desc())
        )
        bots = result.scalars().all()
        return [bot_to_dict(b) for b in bots]

@app.post("/api/v1/bots")
async def create_bot(req: CreateBotReq, user: User = Depends(get_current_user)):
    async with async_session() as session:
        bot = Bot(
            name=req.name, description=req.description,
            bot_key="jj_" + secrets.token_urlsafe(24),
            owner_id=user.id
        )
        session.add(bot)
        await session.commit()
        await session.refresh(bot)
        return bot_to_dict(bot)

@app.post("/api/v1/bots/{bot_id}/rotate-key")
async def rotate_bot_key(bot_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Bot).where((Bot.id == bot_id) & (Bot.owner_id == user.id))
        )
        bot = result.scalar_one_or_none()
        if not bot:
            raise HTTPException(404, "机器人不存在")
        bot.bot_key = "jj_" + secrets.token_urlsafe(24)
        await session.commit()
        await session.refresh(bot)
        return bot_to_dict(bot)

@app.delete("/api/v1/bots/{bot_id}")
async def delete_bot(bot_id: int, user: User = Depends(get_current_user)):
    async with async_session() as session:
        result = await session.execute(
            select(Bot).where((Bot.id == bot_id) & (Bot.owner_id == user.id))
        )
        bot = result.scalar_one_or_none()
        if not bot:
            raise HTTPException(404, "机器人不存在")
        await session.execute(delete(Bot).where(Bot.id == bot_id))
        await session.commit()
        return {"status": "deleted"}

# ========== 机器人 API ==========
@app.get("/bot-api/me")
async def bot_me(bot: Bot = Depends(get_bot_from_key)):
    return {"bot": bot_to_dict(bot), "user_id": bot.id + 1000000}

@app.post("/bot-api/conversations/{conversation_id}/messages")
async def bot_send_message(conversation_id: int, req: BotSendMsgReq, bot: Bot = Depends(get_bot_from_key)):
    bot_user_id = bot.id + 1000000
    async with async_session() as session:
        msg = Message(
            conversation_id=conversation_id, sender_id=bot_user_id,
            content=req.message, message_type="text"
        )
        session.add(msg)
        await session.commit()
        await session.refresh(msg)
        msg_data = {
            "id": msg.id, "conversation_id": msg.conversation_id,
            "sender_id": bot_user_id,
            "sender": {"id": bot_user_id, "username": bot.name, "nickname": bot.name, "is_bot": True},
            "content": msg.content, "message_type": msg.message_type,
            "created_at": msg.created_at.isoformat()
        }
        await manager.broadcast_to_conversation(conversation_id, {
            "type": "message.created", "data": msg_data
        })
        return msg_data

@app.post("/bot-api/users/{user_id}/messages")
async def bot_send_dm(user_id: int, req: BotSendMsgReq, bot: Bot = Depends(get_bot_from_key)):
    bot_user_id = bot.id + 1000000
    async with async_session() as session:
        # 找或创建私聊
        result = await session.execute(
            select(Conversation.id).join(
                ConversationMember, ConversationMember.conversation_id == Conversation.id
            ).where(
                (Conversation.type == "direct") &
                (ConversationMember.user_id == bot_user_id)
            )
        )
        conv_ids = [row[0] for row in result.fetchall()]
        conv_id = None
        for cid in conv_ids:
            member_result = await session.execute(
                select(ConversationMember.user_id).where(ConversationMember.conversation_id == cid)
            )
            members = [row[0] for row in member_result.fetchall()]
            if user_id in members and len(members) == 2:
                conv_id = cid
                break
        if not conv_id:
            conv = Conversation(type="direct", title="")
            session.add(conv)
            await session.flush()
            session.add(ConversationMember(conversation_id=conv.id, user_id=bot_user_id))
            session.add(ConversationMember(conversation_id=conv.id, user_id=user_id))
            await session.commit()
            conv_id = conv.id
        msg = Message(
            conversation_id=conv_id, sender_id=bot_user_id,
            content=req.message, message_type="text"
        )
        session.add(msg)
        await session.commit()
        await session.refresh(msg)
        msg_data = {
            "id": msg.id, "conversation_id": conv_id,
            "sender_id": bot_user_id,
            "sender": {"id": bot_user_id, "username": bot.name, "nickname": bot.name, "is_bot": True},
            "content": msg.content, "message_type": msg.message_type,
            "created_at": msg.created_at.isoformat()
        }
        await manager.send_to_user(user_id, {"type": "message.created", "data": msg_data})
        return msg_data

# ========== WebSocket: 用户 ==========
@app.websocket("/ws")
async def user_ws(websocket: WebSocket, token: str):
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        user_id = int(payload.get("sub"))
    except:
        await websocket.close(code=1008)
        return
    async with async_session() as session:
        result = await session.execute(select(User).where(User.id == user_id))
        user = result.scalar_one_or_none()
        if not user:
            await websocket.close(code=1008)
            return
        user.status = "online"
        await session.commit()
    await manager.connect_user(user_id, websocket)
    try:
        while True:
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect_user(user_id)
        async with async_session() as session:
            result = await session.execute(select(User).where(User.id == user_id))
            u = result.scalar_one_or_none()
            if u:
                u.status = "offline"
                await session.commit()

# ========== WebSocket: 机器人 ==========
@app.websocket("/bot/ws")
async def bot_ws(websocket: WebSocket, key: str):
    async with async_session() as session:
        result = await session.execute(select(Bot).where(Bot.bot_key == key))
        bot = result.scalar_one_or_none()
        if not bot:
            await websocket.close(code=1008)
            return
        bot.is_online = True
        bot.last_seen = datetime.utcnow()
        await session.commit()
    bot_user_id = bot.id + 1000000
    await manager.connect_bot(key, websocket, bot_user_id)
    try:
        while True:
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect_bot(key)
        async with async_session() as session:
            result = await session.execute(select(Bot).where(Bot.bot_key == key))
            b = result.scalar_one_or_none()
            if b:
                b.is_online = False
                b.last_seen = datetime.utcnow()
                await session.commit()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
