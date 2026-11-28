import json
import aiofiles
import io

from fastapi import FastAPI, File, UploadFile, Depends, Request, Form, Body, status, HTTPException
import httpx
from datetime import datetime, timezone
from sqlalchemy import *
from httpx import Limits, AsyncClient
from db_init import get_async_session, engine
from model import CustomersDB, ProdDB
from contextlib import asynccontextmanager
from sqlalchemy.ext.asyncio import AsyncSession
import aio_pika
import asyncio
from shared.exception_handler import *
from shared.logger_middleware import *
from shared.logger import *
from geoalchemy2 import WKTElement


class RabbitMQGateway:

    def __init__(self):
        self.connection = None
        self.channel = None
        self.exchange = None

    async def connect(self):
        self.connection = await aio_pika.connect_robust(f"amqp://admin:{os.getenv("DB_PASSWORD")}@rabbitmq/")
        self.channel = await self.connection.channel()

    async def close(self):
        if self.connection:
            await self.connection.close()


MEDIA_KEY = os.getenv("MEDIA_KEY")

limits = Limits(
    max_connections=1000,
    max_keepalive_connections=100,
)


@asynccontextmanager
async def lifespan(cl: FastAPI):
    client = httpx.AsyncClient(limits=limits, timeout=5)
    cl.state.http_client = client
    factory = get_async_session()
    app.state.db = factory
    rabbit = RabbitMQGateway()
    await rabbit.connect()

    user_actions = await rabbit.channel.declare_exchange(
        "v1.exchange.user_actions",
        aio_pika.ExchangeType.DIRECT,
        durable=True
    )

    async with aiofiles.open("static/default_avatar.jpeg", mode="rb") as f:
        avatar_cached = await f.read()

    deletion = await rabbit.channel.declare_queue("v1.queue.deletion")
    await deletion.bind(exchange=user_actions, routing_key="v1.queue.deletion")

    changes = await rabbit.channel.declare_queue("v1.queue.changes")
    await changes.bind(exchange=user_actions, routing_key="v1.queue.changes")

    app.state.d_queue = deletion
    app.state.c_queue = changes
    app.state.avatar_cached = avatar_cached
    app.state.task = asyncio.create_task((main()))

    try:
        yield
    finally:
        await client.aclose()
        await engine.dispose()
        await rabbit.close()
        app.state.task.cancel()


async def get_httpx(request: Request) -> httpx.AsyncClient:
    return request.app.state.http_client


async def get_avatar():
    return app.state.avatar_cached


app = FastAPI(lifespan=lifespan)

app.add_exception_handler(Exception, universal_server_error_handler)
app.add_exception_handler(StarletteException, universal_server_http_error_handler)
app.middleware("http")(request_trace)

import os

URL = "https://suggestions.dadata.ru/suggestions/api/4_1/rs/suggest/address"
API_KEY = os.getenv("API_KEY")


async def request_to_geocoder(
        address: str,
):
    client = app.state.http_client

    res = await client.post(URL, json={"count": 1, "query": address},
                headers={"Authorization": f"Token {API_KEY}", "Content-Type": "application/json",
                         "Accept": "application/json"})

    if res.status_code == 200:
        return res.json()["suggestions"][0]["data"]["geo_lat"], res.json()["suggestions"][0]["data"]["geo_lon"]

    else:
        return -1

async def get_db():
    factory = app.state.db
    async with factory() as session:
        yield session


async def delete_user(
        uid: str,
        role: str,
        eng,
):
    cls = CustomersDB if role == "1" else ProdDB

    async with eng() as db:
        users = await db.execute(select(cls).where(cls.id == uid))
        user = users.scalar_one_or_none()
        avatar = user.image

        await db.delete(user)

        client = app.state.http_client

        resp = await client.delete(f"http://media-service:5001/api/v1/media/delete-image/{avatar}",
                                   headers={"X-Key": MEDIA_KEY})

        if resp.status_code != 200:
            logger.error(
                "External server error has occurred!", extra={
                    "status_code": resp.status_code,
                    "user_id": uid,
                    "error": resp.text[:500],
                    "request_id": request_id.get(),
                }
            )

        await db.commit()


async def change_email(
        uid: str,
        role: str,
        eng,
        changed: str
):
    async with eng() as db:
        cls = CustomersDB if role == "1" else ProdDB
        users = await db.execute(select(cls).where(cls.id == uid))
        user = users.scalar_one_or_none()

        user.email = changed
        await db.commit()


async def listen_deletion():
    async with app.state.d_queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                data = json.loads(message.body.decode())
                uid = data["X-User-Id"]
                role = data["X-Role"]

                await delete_user(uid, role, app.state.db)


async def listen_changes():
    async with app.state.c_queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                data = json.loads(message.body.decode())
                uid = data["X-User-Id"]
                role = data["X-Role"]
                value = data["X-Changed-Value"]

                await change_email(uid, role, app.state.db, value)


async def main():
    await asyncio.gather(
        listen_deletion(),
        listen_changes()
    )


@app.post("/api/v1/users/manip")
async def manipulate(
        request: Request,
        db: AsyncSession = Depends(get_db),
        data: dict = Body,
        client: AsyncClient = Depends(get_httpx),
):
    if request.headers.get("X-User-Id") != '0' or request.headers.get("X-Role") != '0':
        raise HTTPException(
            status_code=403,
            detail="FORBIDDEN",
        )

    destination = request.headers.get("X-Scope")

    if destination[1] != "u":
        raise HTTPException(
            status_code=400,
            detail="MISS_SCOPE",
        )
    else:
        match destination[0]:

            case "u":
                metadata = data["metadata"]
                changed_data = data["changed_data"]

                cls = CustomersDB if metadata["role"] == "1" else ProdDB

                user_id = metadata["user_id"]

                users = await db.execute(select(cls).where(cls.id == str(user_id)))
                user = users.scalar_one_or_none()

                if not user:
                    raise HTTPException(
                        status_code=404,
                        detail="NO_SUCH_USER",
                    )

                for key, value in changed_data.items():
                    if not key in cls.__table__.columns and key not in ["id", "image", "email", "date_created"]:
                        raise HTTPException(
                            status_code=404,
                            detail="NO_SUCH_PARAMETER",
                        )
                    setattr(user, key, value)

                await db.commit()

                logger.info(
                    "Userdata was successfully updated!", extra={
                        "user_id": user_id,
                        "request_id": request_id.get(),
                    }
                )

                return None

            case "g":
                metadata = data["metadata"]

                uid = str(metadata["user_id"])
                role = str(metadata["role"])

                res1 = await client.get(f"http://favourite-service:5005/api/v1/favourites/get-favourites",
                                        headers=request.headers)

                if res1.status_code != 200:
                    logger.error(
                        "External server error has occurred!", extra={
                            "status_code": res1.status_code,
                            "user_id": uid,
                            "error": res1.text[:500],
                            "request_id": request_id.get(),
                        }
                    )
                    raise HTTPException(
                        status_code=res1.status_code,
                        detail=res1.json().get("details"),
                    )

                if role == "1":

                    if not (
                            await db.execute(
                                (exists(CustomersDB).where(CustomersDB.id == CustomersDB).select()))).scalar():
                        raise HTTPException(
                            status_code=404,
                            detail="NO_SUCH_USER",
                        )

                    users = await db.execute(select(CustomersDB).where(CustomersDB.id == uid))
                    user = users.scalar_one_or_none()

                    if user:
                        return {
                            "id": str(user.id),
                            "username": str(user.username),
                            "email": str(user.email),
                            "image": str(user.image),
                            "date_created": str(user.date_created),
                            "full_name": str(user.full_name),
                            "favourites": str(res1.json()["favourites"]),
                        }

                    else:
                        raise HTTPException(
                            status_code=404,
                            detail="NO_SUCH_USER",
                        )

                if role == "2":

                    users = await db.execute(select(ProdDB).where(ProdDB.id == uid))
                    user = users.scalar_one_or_none()

                    res2 = await client.get(f"http://post-service:5003/api/v1/posts/search?fil=author_id={uid}",
                                            headers=request.headers)

                    if res2.status_code != 200:
                        logger.error(
                            "External server error has occurred!", extra={
                                "status_code": res2.status_code,
                                "user_id": uid,
                                "error": res2.text[:500],
                                "request_id": request_id.get(),
                            }
                        )

                        raise HTTPException(
                            status_code=res2.status_code,
                            detail=res2.json().get("details"),
                        )

                    if user:

                        if user.address:
                            address = {
                                "city": str(user.address).split("/")[0],
                                "street": str(user.address).split("/")[1],
                                "house": str(user.address).split("/")[2],
                            }
                        else:
                            address = None

                        return {
                            "id": str(user.id),
                            "name": str(user.name),
                            "email": str(user.email),
                            "image": str(user.image),
                            "date_created": str(user.date_created),
                            "full_name": str(user.full_name),
                            "telephone": str(user.telephone),
                            "description": str(user.description),
                            "delivery_description": str(user.delivery_description),
                            "favourites": str(res1.json()["favourites"]),
                            "address": address,
                            "coordinates": user.coordinate,
                            "posts": str(res2.json()["posts"]),
                        }
                    else:
                        raise HTTPException(
                            status_code=404,
                            detail="NO_SUCH_USER",
                        )
                return None
            case _:
                raise HTTPException(
                    status_code=404,
                    detail="Incorrect scope!",
                )


@app.get("/api/v1/users/user-check")
async def user_check(
        request: Request,
        db: AsyncSession = Depends(get_db),
):
    uid = request.headers.get("User-Id")
    role = request.headers.get("Role")

    if role == "1":

        res = await db.execute(select(exists(CustomersDB).where(CustomersDB.id == uid)))
        if not res.scalar():
            return {
                "status": "True",
            }
        raise HTTPException(
            status_code=404,
            detail="NO_SUCH_USER",
        )

    if role == "2":

        users = await db.execute(select(ProdDB).where(ProdDB.id == uid))
        user = users.scalar_one_or_none()
        if user:
            return {
                "author_name": str(user.name),
                "author_image": str(user.image),
            }
        raise HTTPException(
            status_code=404,
            detail="NO_SUCH_USER",
        )

    raise HTTPException(
        status_code=400,
        detail="INVALID_ROLE",
    )


@app.get("/api/v1/users/get-user")
async def get_user(
        request: Request,
        db: AsyncSession = Depends(get_db),
        client: AsyncClient = Depends(get_httpx),
):
    uid = request.headers.get("X-User-Id")
    role = request.headers.get("X-Role")

    res1 = await client.get(f"http://favourite-service:5005/api/v1/favourites/get-favourites", headers=request.headers)

    if res1.status_code != 200:
        logger.error(
            "External server error has occurred!", extra={
                "status_code": res1.status_code,
                "user_id": uid,
                "error": res1.text[:500],
                "request_id": request_id.get(),
            }
        )

        raise HTTPException(
            status_code=res1.status_code,
            detail=res1.json().get("details"),
        )

    if role == "1":
        users = await db.execute(select(CustomersDB).where(CustomersDB.id == uid))
        user = users.scalar_one_or_none()

        if not user:
            raise HTTPException(
                status_code=404,
                detail="NO_SUCH_USER",
            )

        return {
            "id": str(user.id),
            "username": str(user.username),
            "email": str(user.email),
            "image": str(user.image),
            "date_created": str(user.date_created),
            "full_name": str(user.full_name),
            "favourites": str(res1.json()["favourites"]),
        }
    if role == "2":

        users = await db.execute(select(ProdDB).where(ProdDB.id == uid))
        user = users.scalar_one_or_none()

        if not user:
            raise HTTPException(
                status_code=404,
                detail="NO_SUCH_USER",
            )

        if user.address:
            address = {
                "city": str(user.address).split("/")[0],
                "street": str(user.address).split("/")[1],
                "house": str(user.address).split("/")[2],
            }
        else:
            address = None

        return {
            "id": str(user.id),
            "name": str(user.name),
            "email": str(user.email),
            "image": str(user.image),
            "date_created": str(user.date_created),
            "full_name": str(user.full_name),
            "telephone": str(user.telephone),
            "description": str(user.description),
            "delivery_description": str(user.delivery_description),
            "address": address,
            "coordinates": user.coordinate,
            "favourites": str(res1.json()["favourites"]),
        }

    raise HTTPException(
        status_code=400,
        detail="MISS_SCOPE",
    )


@app.get("/api/v1/users/producers/{uid}")
async def get_user_prod(
        request: Request,
        uid: str,
        db: AsyncSession = Depends(get_db),
        client: AsyncClient = Depends(get_httpx),
):
    res = await client.get(f"http://post-service:5003/api/v1/posts/search?fil=author_id={uid}",
                           headers=request.headers)

    if res.status_code != 200:
        logger.error(
            "External server error has occurred!", extra={
                "status_code": res.status_code,
                "user_id": uid,
                "error": res.text[:500],
                "request_id": request_id.get(),
            }
        )
        raise HTTPException(
            status_code=res.status_code,
            detail=res.json().get("details"),
        )

    users = await db.execute(select(ProdDB).where(ProdDB.id == uid))
    user = users.scalar_one_or_none()

    if not user:
        raise HTTPException(
            status_code=404,
            detail="NO_SUCH_USER",
        )

    if user.address:
        address = {
            "city": str(user.address).split("/")[0],
            "street": str(user.address).split("/")[1],
            "house": str(user.address).split("/")[2],
        }
    else:
        address = None

    return {
        "id": str(user.id),
        "name": str(user.name),
        "email": str(user.email),
        "image": str(user.image),
        "date_created": str(user.date_created),
        "full_name": str(user.full_name),
        "telephone": str(user.telephone),
        "description": str(user.description),
        "delivery_description": str(user.delivery_description),
        "address": address,
        "coordinates": user.coordinate,
        "posts": str(res.json()["posts"]),
    }


@app.get("/api/v1/users/producers/post/{uid}")
async def get_user_prod_case_post(
        uid: str,
        db: AsyncSession = Depends(get_db),
):
    users = await db.execute(select(ProdDB).where(ProdDB.id == uid))
    user = users.scalar_one_or_none()

    if not user:
        raise HTTPException(
            status_code=404,
            detail="NO_SUCH_USER",
        )

    if user.address:
        address = {
            "city": str(user.address).split("/")[0],
            "street": str(user.address).split("/")[1],
            "house": str(user.address).split("/")[2],
        }
    else:
        address = None

    return {
        "id": str(user.id),
        "name": str(user.name),
        "email": str(user.email),
        "image": str(user.image),
        "date_created": str(user.date_created),
        "full_name": str(user.full_name),
        "telephone": str(user.telephone),
        "description": str(user.description),
        "address": address,
        "coordinates": user.coordinate,
        "delivery_description": str(user.delivery_description),
    }


@app.post("/api/v1/users/add-user")
async def add_user(
        db: AsyncSession = Depends(get_db),
        client: AsyncClient = Depends(get_httpx),
        username: str = Form(...),
        email: str = Form(...),
        role: str = Form(...),
        uid: str = Form(...),
        telephone: str = Form(...),
        avatar=Depends(get_avatar),
):
    async def read_file():
        stream = io.BytesIO(avatar)
        while chunk := stream.read(64 * 1024):
            yield chunk

    filename = str(uuid.uuid4())

    req = client.build_request(
        method="POST",
        url="http://media-service:5001/api/v1/media/add-image/jpeg",
        headers={"X-Key": MEDIA_KEY, "X-Name": filename},
        content=read_file(),
    )

    resp = await client.send(req, stream=True)

    if resp.status_code != 200:
        logger.error(
            "External server error has occurred!", extra={
                "status_code": resp.status_code,
                "user_id": uid,
                "error": resp.text[:500],
                "request_id": request_id.get(),
            }
        )

        raise HTTPException(
            status_code=resp.status_code,
            detail=resp.json().get("details"),
        )
    else:
        user = CustomersDB(id=uid, username=username, email=email, date_created=datetime.now(timezone.utc),
                           image=str(filename + '.' + "jpeg")) if role == "1" else ProdDB(
            name=username, id=uid, email=email,
            date_created=datetime.now(
                timezone.utc),
            image=str(filename + '.' + "jpeg"),
            telephone=telephone, )
        db.add(user)
        await db.commit()

        logger.info(
            "User profile was successfully created!", extra={
                "user_id": uid,
                "request_id": request_id.get(),
            }
        )


@app.post("/api/v1/users/change-userdata", status_code=204)
async def change_userdata(
        request: Request,
        db: AsyncSession = Depends(get_db),
        changed_data: dict = Body,
):
    uid = request.headers.get("X-User-Id")
    role = request.headers.get("X-Role")
    cls = CustomersDB if role == "1" else ProdDB

    users = await db.execute(select(cls).where(cls.id == uid))
    user = users.scalar_one_or_none()

    for key, value in changed_data.items():
        if not key in cls.__table__.columns.keys() or key in ["id", "image", "email", "date_created", "coordinates"]:
            raise HTTPException(
                status_code=404,
                detail="MISS_PARAMETER",
            )

        if key == "address":
            res = await request_to_geocoder(value)
            if res == -1:
                continue

            setattr(user, "coordinates", WKTElement(
                f"POINT({res[0]} {res[1]})", srid=4326), )

        setattr(user, key, value)

        await db.commit()

    logger.info(
        "Userdata was successfully updated!", extra={
            "user_id": uid,
            "request_id": request_id.get(),
        }
    )


@app.post("/api/v1/users/change-avatar", status_code=204)
async def change_avatar(
        request: Request,
        db: AsyncSession = Depends(get_db),
        client: AsyncClient = Depends(get_httpx),
        avatar: UploadFile = File(),
):
    uid = request.headers.get("X-User-Id")
    role = request.headers.get("X-Role")
    cls = CustomersDB if role == "1" else ProdDB

    filename = await db.execute(select(cls.image).where(cls.id == uid))

    async def read_file():
        while chunk := await avatar.read(64 * 1024):
            yield chunk

    req = client.build_request(
        method="POST",
        url=f"http://media-service:5001/api/v1/media/add-image/{filename}",
        headers={"X-Key": MEDIA_KEY, "X-Name": filename},
        content=read_file(),
    )

    resp = await client.send(req, stream=True)

    if resp.status_code != 200:
        logger.error(
            "External server error has occurred!", extra={
                "status_code": resp.status_code,
                "user_id": uid,
                "error": resp.text[:500],
                "request_id": request_id.get(),
            }
        )
        raise HTTPException(
            status_code=resp.status_code,
            detail=resp.json().get("details"),
        )

    logger.info(
        "Userdata was successfully updated!", extra={
            "user_id": uid,
            "request_id": request_id.get(),
        }
    )


@app.post("/api/v1/users/support-request", status_code=204)
async def report(
        request: Request,
        data: str = Form(...),
        client: AsyncClient = Depends(get_httpx),
):
    uid = request.headers.get("X-User-Id")

    if len(data) > 1500:
        raise HTTPException(
            status_code=400,
            detail="MISS_REQUIREMENT",
        )

    metadata = {
        "uid": uid,
        "details": {
            "role": request.headers.get("X-Role"),
            "text": data, },
        "theme": "SUPPORT",
    }

    resp = await client.post("http://admin-service:5006/api/v1/management/web-health/request", json=metadata)

    if resp.status_code != 200:
        logger.error(
            "External server error has occurred!", extra={
                "status_code": resp.status_code,
                "user_id": uid,
                "error": resp.text[:500],
                "request_id": request_id.get(),
            }
        )

        raise HTTPException(
            status_code=resp.status_code,
            detail=resp.json().get("details"),
        )

    logger.info(
        "User request was successfully submitted!", extra={
            "user_id": uid,
            "request_id": request_id.get(),
        }
    )