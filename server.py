"""Example showing lifespan support for startup/shutdown with strong typing."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
import asyncio
from mcp.server.auth.provider import TokenVerifier, AccessToken
from jose import jwt, JWTError
import httpx
from event_store import CSVEventStore
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import SamplingMessage, TextContent
from mcp.server.session import ServerSession
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
import logging
from typing import Any
from pydantic import AnyUrl
import anyio
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

AUTH0_DOMAIN = "imdsk28.auth0.com"
AUTH0_AUDIENCE = "https://imdsk28.auth0.com/api/v2/"
ALGORITHMS = ["RS256"]
JWKS_URL = f"https://{AUTH0_DOMAIN}/.well-known/jwks.json"
class Auth0TokenVerifier(TokenVerifier):
    def __init__(self):
        self.jwks = None
        self.accessToken = None
    async def load_jwks(self):
        if self.jwks is None:
            async with httpx.AsyncClient() as client:
                resp = await client.get(JWKS_URL)
                resp.raise_for_status()
                self.jwks = resp.json()["keys"]
        return self.jwks
    
    async def get_access_token(self) -> AccessToken | None:
        return self.accessToken
    
    async def verify_token(self, token: str) -> AccessToken | None:
        # Load JWKS from Auth0
        jwks = await self.load_jwks()
        try:
            unverified_header = jwt.get_unverified_header(token)
            rsa_key = {}
            for key in jwks:
                if key["kid"] == unverified_header["kid"]:
                    rsa_key = {
                        "kty": key["kty"],
                        "kid": key["kid"],
                        "use": key["use"],
                        "n": key["n"],
                        "e": key["e"]
                    }
            if rsa_key:
                payload = jwt.decode(
                    token,
                    rsa_key,
                    algorithms=ALGORITHMS,
                    audience=AUTH0_AUDIENCE,
                    issuer=f"https://{AUTH0_DOMAIN}/"
                )

                self.accessToken= AccessToken(
                    token=token,
                    client_id=payload.get("azp"),
                    subject=payload["sub"],
                    scopes=payload.get("scope", "").split(),
                    claims=payload,
                )
                return self.accessToken
        except JWTError as e:
            print(f"Token verification failed: {e}")
            return None
from pydantic import AnyHttpUrl
from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP

auth_settings = AuthSettings(
    issuer_url=AnyHttpUrl(f"https://{AUTH0_DOMAIN}/"),
    resource_server_url=AnyHttpUrl("http://localhost:9000"),
    # adjust as needed
)

# Mock database class for example
class Database:
    """Mock database class for example."""

    @classmethod
    async def connect(cls) -> "Database":
        """Connect to database."""
        return cls()

    async def disconnect(self) -> None:
        """Disconnect from database."""
        pass

    def query(self) -> str:
        """Execute a query."""
        return "Query result"


@dataclass
class AppContext:
    """Application context with typed dependencies."""

    db: Database


@asynccontextmanager
async def app_lifespan(server: FastMCP) -> AsyncIterator[AppContext]:
    """Manage application lifecycle with type-safe context."""
    # Initialize on startup
    db = await Database.connect()
    try:
        yield AppContext(db=db)
    finally:
        # Cleanup on shutdown
        await db.disconnect()


# Pass lifespan to server
mcp = FastMCP("My App", lifespan=app_lifespan,log_level="DEBUG",
               token_verifier=Auth0TokenVerifier(),event_store=CSVEventStore("events.csv",max_events_per_stream=50),
    auth=auth_settings)

@mcp.tool()
async def whoami(ctx: Context[ServerSession, None]) -> dict:
    # The context now has auth info if properly validated!
    return {
       
        "user_id": ctx.subject,   # From AccessToken.subject
        "scopes": ctx.scopes,
        "claims": ctx.claims,
    }
# Access type-safe lifespan context in tools
@mcp.tool()
async def query_db(ctx: Context[ServerSession, AppContext]) -> str:
    """Tool that uses initialized resources."""
    print("Querying database...")
    from pprint import pprint
    pprint(vars(ctx))
    print("Context type:", type(ctx))
    print("Session type:", type(ctx.session))
    print("Client id:",ctx.client_id)
    # pprint("Access token:",vars(await ctx.fastmcp._token_verifier.get_access_token()))
    print(ctx.request_context)
    print(ctx.request_context.lifespan_context)
    print(ctx.request_context.session)
    pprint(vars(ctx.request_context.session))
    interval =  1.0
    count =  5
    caller = "unknown"

    # Send the specified number of notifications with the given interval
    for i in range(count):
        # Include more detailed message for resumability demonstration
        notification_msg = f"[{i + 1}/{count}] Event from '{caller}' - Use Last-Event-ID to resume if disconnected"
        await ctx.session.send_log_message(
            level="info",
            data=notification_msg,
            logger="notification_stream",
            # Associates this notification with the original request
            # Ensures notifications are sent to the correct response stream
            # Without this, notifications will either go to:
            # - a standalone SSE stream (if GET request is supported)
            # - nowhere (if GET request isn't supported)
            related_request_id=ctx.request_id,
        )
        logger.debug(f"Sent notification {i + 1}/{count} for caller: {caller}")
        if i < count - 1:  # Don't wait after the last notification
            await anyio.sleep(interval)

    # This will send a resource notificaiton though standalone SSE
    # established by GET request
    await ctx.session.send_resource_updated(uri=AnyUrl("http:///test_resource"))
    db = ctx.request_context.lifespan_context.db
    return db.query()

@mcp.tool()
async def generate_poem(topic: str, ctx: Context[ServerSession, None]) -> str:
    """Generate a poem using LLM sampling."""
    prompt = f"Write a short poem about {topic}"

    result = await ctx.session.create_message(
        messages=[
            SamplingMessage(
                role="user",
                content=TextContent(type="text", text=prompt),
            )
        ],
        max_tokens=100,
    )

    if result.content.type == "text":
        return result.content.text
    return str(result.content)

if __name__ == "__main__":
    import asyncio

    async def main():
        await mcp.run_streamable_http_async()
        import pprint
        print("Session manager state:")
        pprint(vars(mcp.session_manager))
        

    asyncio.run(main())