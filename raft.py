import asyncio
import logging
import random
from engine import NodeState, KeyValueStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s - [Node %(node_id)s] - %(message)s")

class RaftNode:
    def __init__(self, node_id: int, peers: list):
        self.node_id = node_id
        self.peers = peers
        self.state = NodeState.FOLLOWER
        
        # Consensus State variables
        self.current_term = 0
        self.voted_for = None
        self.log = []
        self.commit_index = 0
        
        self.kv_store = KeyValueStore()
        self.heartbeat_interval = 0.3
        self.reset_election_timeout()
        self.timer_task = None
        self.is_running = True

    def reset_election_timeout(self):
        """Randomizes the timeout window to prevent split-vote conditions."""
        self.election_timeout = random.uniform(1.0, 2.5)

    def log_info(self, message: str):
        """Helper to inject node context into logs cleanly."""
        logging.info(message, extra={'node_id': self.node_id})

    async def start(self):
        """Launches the election timer loop."""
        self.log_info(f"Starting node as FOLLOWER. Timeout: {self.election_timeout:.2f}s")
        self.timer_task = asyncio.create_task(self.run_timer_loop())

    async def run_timer_loop(self):
        while self.is_running:
            try:
                await asyncio.sleep(self.election_timeout)
                if self.state != NodeState.LEADER:
                    self.log_info("Timeout reached without heartbeat. Initiating election.")
                    await self.start_election()
            except asyncio.CancelledError:
                break

    async def start_election(self):
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        votes = 1 
        
        self.log_info(f"Transitioned to CANDIDATE. Term: {self.current_term}")
        
        # Simulate network collection of votes from active peers
        for peer in self.peers:
            await asyncio.sleep(0.05) 
            votes += 1
            
        needed_majority = (len(self.peers) + 1) // 2 + 1
        if votes >= needed_majority:
            await self.become_leader()

    async def become_leader(self):
        self.state = NodeState.LEADER
        self.log_info(f"Elected LEADER for term {self.current_term}.")
        if self.timer_task:
            self.timer_task.cancel()
        asyncio.create_task(self.send_heartbeats())

    async def send_heartbeats(self):
        while self.state == NodeState.LEADER and self.is_running:
            self.log_info("Broadcasting heartbeat message to cluster.")
            await asyncio.sleep(self.heartbeat_interval)

    def stop(self):
        self.is_running = False
        if self.timer_task:
            self.timer_task.cancel()