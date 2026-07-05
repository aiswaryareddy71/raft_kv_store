import asyncio
from enum import Enum

class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class LogEntry:
    def __init__(self, term: int, command: str):
        self.term = term
        self.command = command

    def to_dict(self):
        return {"term": self.term, "command": self.command}

class KeyValueStore:
    def __init__(self):
        self.kv = {}
        self.lock = asyncio.Lock()

    async def execute_command(self, command_str: str) -> str:
        """Parses and executes queries safely using a lock primitive."""
        async with self.lock:
            parts = command_str.split()
            if not parts:
                return "ERROR: Empty command"
            
            op = parts[0].upper()
            if op == "SET" and len(parts) == 3:
                self.kv[parts[1]] = parts[2]
                return "OK"
            elif op == "GET" and len(parts) == 2:
                return self.kv.get(parts[1], "KEY_NOT_FOUND")
            return "ERROR: Invalid syntax"