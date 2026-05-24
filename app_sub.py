import hashlib
import random
import time
from typing import Dict, List, Optional


class StorageNode:
    """Represents a physical hard drive/server in an Indian data center."""
    def __init__(self, node_id: str, zone: str):
        self.node_id = node_id
        self.zone = zone
        self.storage: Dict[str, bytes] = {}
        self.is_online = True

    def write(self, block_id: str, data: bytes) -> bool:
        if not self.is_online:
            return False
        self.storage[block_id] = data
        return True

    def read(self, block_id: str) -> Optional[bytes]:
        if not self.is_online or block_id not in self.storage:
            return None
        return self.storage[block_id]


class MockS3Engine:
    """The central coordinator managing object placement and redundancy in ap-south-1."""
    def __init__(self, replication_factor: int = 3):
        self.replication_factor = replication_factor
        self.nodes: List[StorageNode] = []
        # Metadata catalog: Maps Object Key -> List of Node IDs storing it
        self.metadata_catalog: Dict[str, List[str]] = {}

    def add_node(self, node: StorageNode):
        self.nodes.append(node)

    def _get_healthy_nodes_by_zone(self) -> Dict[str, List[StorageNode]]:
        """Groups active nodes by their Mumbai availability zone."""
        zones = {}
        for node in self.nodes:
            if node.is_online:
                zones.setdefault(node.zone, []).append(node)
        return zones

    def put_object(self, key: str, data: bytes) -> bool:
        """
        Uploads an object and replicates it across distinct Mumbai Availability Zones.
        """
        print(f"\n[PUT] Uploading '{key}'...")
        block_id = hashlib.sha256(key.encode()).hexdigest()
        zone_map = self._get_healthy_nodes_by_zone()
        
        if len(zone_map) < self.replication_factor:
            print("❌ Error: Not enough healthy Availability Zones in ap-south-1 to meet replication factor!")
            return False

        # Pick one random node from each available zone to guarantee geographic separation within India
        target_nodes: List[StorageNode] = []
        chosen_zones = random.sample(list(zone_map.keys()), self.replication_factor)
        
        for zone in chosen_zones:
            node = random.choice(zone_map[zone])
            target_nodes.append(node)

        # Write data to the selected nodes
        successful_nodes = []
        for node in target_nodes:
            if node.write(block_id, data):
                successful_nodes.append(node.node_id)
                print(f"  -> Successfully stored block on {node.node_id} ({node.zone})")

        # Quorum check: Ensure replication is complete before acknowledging the user
        if len(successful_nodes) == self.replication_factor:
            self.metadata_catalog[key] = successful_nodes
            print(f"✅ Success: '{key}' safely replicated across India region.")
            return True
        else:
            print("❌ Error: Write quorum failed.")
            return False

    def get_object(self, key: str) -> Optional[bytes]:
        """
        Fetches an object. As long as ONE Indian replica zone is alive, the read succeeds.
        """
        print(f"\n[GET] Fetching '{key}'...")
        if key not in self.metadata_catalog:
            print("❌ Error: 404 Object Not Found.")
            return None

        block_id = hashlib.sha256(key.encode()).hexdigest()
        target_node_ids = self.metadata_catalog[key]

        # Try reading from any available node hosting the data
        for node in self.nodes:
            if node.node_id in target_node_ids and node.is_online:
                data = node.read(block_id)
                if data:
                    print(f"  -> Retrieved data from {node.node_id} ({node.zone})")
                    return data

        print("❌ Error: 500 Data Unavailable (All Indian replica zones are offline!).")
        return None

    def self_heal(self):
        """
        Background process: Scans metadata, detects missing replicas,
        and regenerates them on healthy Indian nodes.
        """
        print("\n[SELF-HEAL] Running background health check...")
        for key, assigned_nodes in self.metadata_catalog.items():
            block_id = hashlib.sha256(key.encode()).hexdigest()
            
            # Find which assigned nodes went offline
            alive_nodes = [n for n in self.nodes if n.node_id in assigned_nodes and n.is_online]
            dead_node_ids = [nid for nid in assigned_nodes if nid not in [n.node_id for n in alive_nodes]]

            if dead_node_ids:
                print(f"  ⚠️ Warning: '{key}' has lost {len(dead_node_ids)} replica(s). Fixing...")
                if not alive_nodes:
                    print(f"  ❌ Critical: Data lost for '{key}'. No online replicas found in India.")
                    continue

                # Fetch data from an active survivor
                survivor_data = alive_nodes[0].read(block_id)
                
                # Find a new home for the replica in a healthy zone
                zone_map = self._get_healthy_nodes_by_zone()
                
                new_node = None
                for zone, nodes in zone_map.items():
                    for node in nodes:
                        if node.node_id not in assigned_nodes:
                            new_node = node
                            break
                    if new_node:
                        break

                if new_node:
                    new_node.write(block_id, survivor_data)
                    # Update metadata mapping
                    assigned_nodes.remove(dead_node_ids[0])
                    assigned_nodes.append(new_node.node_id)
                    print(f"  -> Recovered replica onto {new_node.node_id} ({new_node.zone}).")
                else:
                    print("  ❌ Recovery failed: No available storage nodes found.")


# --- Simulation Run ---
if __name__ == "__main__":
    # 1. Initialize S3 Engine with 3-way cross-AZ replication
    s3 = MockS3Engine(replication_factor=3)

    # 2. Deploy 6 Storage Nodes across 3 Mumbai Availability Zones (ap-south-1a, b, and c)
    node1 = StorageNode("node-ap-south-1a-1", "ap-south-1a")
    node2 = StorageNode("node-ap-south-1a-2", "ap-south-1a")
    node3 = StorageNode("node-ap-south-1b-1", "ap-south-1b")
    node4 = StorageNode("node-ap-south-1b-2", "ap-south-1b")
    node5 = StorageNode("node-ap-south-1c-1", "ap-south-1c")
    node6 = StorageNode("node-ap-south-1c-2", "ap-south-1c")

    for node in [node1, node2, node3, node4, node5, node6]:
        s3.add_node(node)

    # 3. Save an object
    secret_data = b"Namaste! This payload is safely stored in the Mumbai region."
    s3.put_object("aadhaar_backup.pdf", secret_data)

    # 4. Read it back
    s3.get_object("aadhaar_backup.pdf")

    # 5. SIMULATE REGIONAL AZ FAILURE: Kill entire data center zone 'ap-south-1b'
    print("\n💥 CHAOS: Unexpected power grid failure takes down availability zone 'ap-south-1b'!")
    node3.is_online = False
    node4.is_online = False

    # 6. Read it back again (Should still work flawlessly because of ap-south-1a and 1c)
    file_data = s3.get_object("aadhaar_backup.pdf")
    print(f"Resulting Payload: {file_data}")

    # 7. Trigger Self-Healing mechanism to automatically restore 3x replication factor
    s3.self_heal()
    
    # Verify metadata shows it has been re-routed to a healthy alternative node
    s3.get_object("aadhaar_backup.pdf")