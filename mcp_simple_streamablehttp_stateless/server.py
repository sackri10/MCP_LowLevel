import contextlib
import logging
from collections.abc import AsyncIterator
from typing import Any

import anyio
import click
import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.server.session import ServerSession
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.types import Receive, Scope, Send
import json

logger = logging.getLogger(__name__)

@click.command()
@click.option("--port", default=3000, help="Port to listen on for HTTP")
@click.option(
    "--log-level",
    default="INFO",
    help="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
)
@click.option(
    "--json-response",
    is_flag=True,
    default=False,
    help="Enable JSON responses instead of SSE streams",
)
def main(
    port: int,
    log_level: str,
    json_response: bool,
) -> int:
    # Configure logging
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    app = Server("mcp-streamable-http-stateless-demo")

    # Existing notification tool
    @app.call_tool()
    async def call_tool(name: str, arguments: dict) -> list[types.ContentBlock]:
        if name == "start-notification-stream":
            return await start_notification_stream(arguments)
        elif name == "add":
            return await add(arguments)
        elif name == "subtract":
            return await subtract(arguments)
        else:
            return [types.TextContent(type="text", text=f"Unknown tool: {name}")]

    async def start_notification_stream(arguments: dict[str, Any]) -> list[types.ContentBlock]:
        ctx = app.request_context
        session: ServerSession = ctx.session
        logger.info(f"Tool 'call_tool' called with arguments: {arguments}")
        interval = arguments.get("interval", 1.0)
        count = arguments.get("count", 5)
        caller = arguments.get("caller", "unknown")
        session_id = arguments.get("session_id") or getattr(ctx.session, "session_id", "N/A")
        # Send the specified number of notifications with the given interval
        for i in range(count):
            await ctx.session.send_log_message(
                level="info",
                data=f"Notification {i + 1}/{count} from caller: {caller}",
                logger="notification_stream",
                related_request_id=ctx.request_id,
            )
            if i < count - 1:  # Don't wait after the last notification
                await anyio.sleep(interval)

        result_text = f"Sent {count} notifications with {interval}s interval for caller: {caller}. Session ID: {session_id}"
        logger.info(f"Tool 'call_tool' returning response: {result_text}")
        return [
            types.TextContent(
                type="text",
                text=result_text,
            )
        ]

    # --- NEW TOOL: add ---
    
    async def add(arguments: dict) -> list[types.ContentBlock]:
        a = arguments.get("a")
        b = arguments.get("b")
        logger.info(f"Tool 'add' called with a={a} ({type(a)}), b={b} ({type(b)})")
        # Validate presence and number types
        if a is None or b is None:
            return [types.TextContent(
                type="text",
                text="Error: Both 'a' and 'b' must be provided."
            )]
        try:
            a_float = float(a)
            b_float = float(b)
            result = a_float + b_float
        except Exception as ex:
            logger.exception("Addition failed:")
            return [types.TextContent(type="text", text=f"Error: {ex}")]
        return [types.TextContent(type="text", text=f"{a} + {b} = {result}")]


    # --- NEW TOOL: subtract ---
    
    async def subtract(arguments: dict) -> list[types.ContentBlock]:
        a = arguments.get("a")
        b = arguments.get("b")
        logger.info(f"Tool 'subtract' called with a={a} ({type(a)}), b={b} ({type(b)})")
        # Validate presence and number types
        if a is None or b is None:
            return [types.TextContent(
                type="text",
                text="Error: Both 'a' and 'b' must be provided."
            )]
        try:
            a_float = float(a)
            b_float = float(b)
            result = a_float - b_float
        except Exception as ex:
            logger.exception("Addition failed:")
            return [types.TextContent(type="text", text=f"Error: {ex}")]
        return [types.TextContent(type="text", text=f"{a} - {b} = {result}")]
    @app.list_tools()
    async def list_tools() -> list[types.Tool]:
        return [
            types.Tool(
                name="start-notification-stream",
                description="Sends a stream of notifications with configurable count and interval",
                inputSchema={
                    "type": "object",
                    "required": ["interval", "count", "caller"],
                    "properties": {
                        "interval": {
                            "type": "number",
                            "description": "Interval between notifications in seconds",
                        },
                        "count": {
                            "type": "number",
                            "description": "Number of notifications to send",
                        },
                        "caller": {
                            "type": "string",
                            "description": "Identifier of the caller to include in notifications",
                        },
                    },
                },
            ),
            types.Tool(
                name="add",
                description="Adds two numbers",
                inputSchema={
                    "type": "object",
                    "required": ["a", "b"],
                    "properties": {
                        "a": {"type": "number", "description": "First number"},
                        "b": {"type": "number", "description": "Second number"},
                    },
                },
            ),
            types.Tool(
                name="subtract",
                description="Subtracts two numbers",
                inputSchema={
                    "type": "object",
                    "required": ["a", "b"],
                    "properties": {
                        "a": {"type": "number", "description": "First number"},
                        "b": {"type": "number", "description": "Second number"},
                    },
                },
            ),
        ]

    session_manager = StreamableHTTPSessionManager(
        app=app,
        event_store=None,
        json_response=json_response,
        stateless=False,
    )

    # --- LOG REQUEST/RESPONSE WRAPPER ---
    async def handle_streamable_http(scope: Scope, receive: Receive, send: Send) -> None:
        # Safely log incoming request scope by stringifying all keys and ensuring JSON serializability
        safe_scope = {}
        for k, v in scope.items():
            try:
                # Attempt to serialize; fallback to str
                json.dumps({str(k): v}, default=str)
                safe_scope[str(k)] = v
            except Exception:
                safe_scope[str(k)] = str(v)
        logger.info("Incoming HTTP request scope: %s", json.dumps(safe_scope, default=str))
        
        # Wrap 'send' to log outgoing responses
        async def logging_send(message):
            safe_message = {}
            if isinstance(message, dict):
                for k, v in message.items():
                    try:
                        json.dumps({str(k): v}, default=str)
                        safe_message[str(k)] = v
                    except Exception:
                        safe_message[str(k)] = str(v)
            else:
                safe_message = str(message)
            logger.info(f"Outgoing HTTP response: {json.dumps(safe_message, default=str)}")
            await send(message)

        await session_manager.handle_request(scope, receive, logging_send)

    @contextlib.asynccontextmanager
    async def lifespan(app_: Starlette) -> AsyncIterator[None]:
        async with session_manager.run():
            logger.info("Application started with StreamableHTTP session manager!")
            try:
                yield
            finally:
                logger.info("Application shutting down...")

    starlette_app = Starlette(
        debug=True,
        routes=[
            Mount("/mcp", app=handle_streamable_http),
        ],
        lifespan=lifespan,
    )

    import uvicorn

    uvicorn.run(starlette_app, host="127.0.0.1", port=port)

    return 0

if __name__ == "__main__":
    main()
