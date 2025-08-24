import csv
import json
import logging
from dataclasses import dataclass
from uuid import uuid4
from pathlib import Path
from collections import deque
from dataclasses import dataclass
import dataclasses
from mcp.server.streamable_http import EventCallback, EventId, EventMessage, EventStore, StreamId
from mcp.types import JSONRPCMessage

logger = logging.getLogger(__name__)


@dataclass
class EventEntry:
    event_id: EventId
    stream_id: StreamId
    message: JSONRPCMessage


class CSVEventStore(EventStore):
    """
    CSV-backed implementation of the EventStore.
    Persists events in a CSV so they survive restarts.
    """

    def __init__(self, file_path: str, max_events_per_stream: int = 100):
        self.file_path = Path(file_path)
        self.max_events_per_stream = max_events_per_stream

        # In-memory structures for fast replay
        self.streams: dict[StreamId, deque[EventEntry]] = {}
        self.event_index: dict[EventId, EventEntry] = {}

        # Ensure CSV file exists with header
        if not self.file_path.exists():
            with self.file_path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=["event_id", "stream_id", "message"])
                writer.writeheader()
        else:
            self._load_from_csv()

    def _load_from_csv(self):
        """Load existing events from CSV into memory (bounded per stream)."""
        with self.file_path.open("r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                try:
                    event_id = row["event_id"]
                    stream_id = row["stream_id"]
                    message = json.loads(row["message"])
                    entry = EventEntry(event_id=event_id, stream_id=stream_id, message=message)

                    if stream_id not in self.streams:
                        self.streams[stream_id] = deque(maxlen=self.max_events_per_stream)
                    if len(self.streams[stream_id]) == self.max_events_per_stream:
                        oldest = self.streams[stream_id][0]
                        self.event_index.pop(oldest.event_id, None)

                    self.streams[stream_id].append(entry)
                    self.event_index[event_id] = entry

                except Exception as e:
                    logger.error(f"Failed to load event row {row}: {e}")

    async def store_event(self, stream_id: StreamId, message: JSONRPCMessage) -> EventId:
        event_id = str(uuid4())

        # Convert JSONRPCMessage to dict for serialization
        if dataclasses.is_dataclass(message):
            message_dict = dataclasses.asdict(message)
        elif hasattr(message, "dict"):
            message_dict = message.dict()
        elif hasattr(message, "as_dict"):
            message_dict = message.as_dict()
        else:
            # If already a dict or JSON compatible
            message_dict = message

        entry = EventEntry(event_id=event_id, stream_id=stream_id, message=message_dict)

        # rest of your code...
        with self.file_path.open("a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["event_id", "stream_id", "message"])
            writer.writerow({
                "event_id": event_id,
                "stream_id": stream_id,
                "message": json.dumps(message_dict),
            })

        return event_id

    async def replay_events_after(
        self,
        last_event_id: EventId,
        send_callback: EventCallback,
    ) -> StreamId | None:
        if last_event_id not in self.event_index:
            logger.warning(f"Event ID {last_event_id} not found in store")
            return None

        last_event = self.event_index[last_event_id]
        stream_id = last_event.stream_id
        stream_events = self.streams.get(stream_id, deque())

        found_last = False
        for event in stream_events:
            if found_last:
                await send_callback(EventMessage(event.message, event.event_id))
            elif event.event_id == last_event_id:
                found_last = True

        return stream_id
