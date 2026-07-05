import asyncio
from raft import RaftNode

async def main():
    print("--- Initializing 3-Node Local Cluster Simulation ---")
    
    # Instantiate the node setup objects
    node1 = RaftNode(node_id=1, peers=[2, 3])
    node2 = RaftNode(node_id=2, peers=[1, 3])
    node3 = RaftNode(node_id=3, peers=[1, 2])
    
    cluster = [node1, node2, node3]
    
    # Run nodes concurrently
    tasks = [asyncio.create_task(node.start()) for node in cluster]
    
    # Allow the cluster to run for 4 seconds to observe elections and heartbeats
    await asyncio.sleep(4.0)
    
    print("\n--- Halting Cluster Simulation ---")
    for node in cluster:
        node.stop()
        
    for task in tasks:
        task.cancel()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except asyncio.CancelledError:
        pass