"""Raft protocol implementation for cluster metadata consistency."""

import asyncio
import json
import logging
import random
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timedelta

logger = logging.getLogger("websockets.cluster.raft")


class RaftState:
    """Raft node states."""
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class RaftNode:
    """
    Raft protocol implementation for a cluster node.
    
    Args:
        node_id: Unique identifier for the node
        cluster_node: Reference to the cluster node
        election_timeout_range: Tuple of min and max election timeout in seconds
        heartbeat_interval: Heartbeat interval in seconds
    """
    
    def __init__(
        self,
        node_id: str,
        cluster_node: "ClusterNode",  # type: ignore
        election_timeout_range: Tuple[float, float] = (0.5, 1.5),
        heartbeat_interval: float = 0.1
    ):
        self.node_id = node_id
        self.cluster_node = cluster_node
        self.state = RaftState.FOLLOWER
        
        # Raft parameters
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.log: List[Dict[str, Any]] = []  # Raft log entries
        self.commit_index = 0
        self.last_applied = 0
        
        # Leader-specific
        self.next_index: Dict[str, int] = {}  # For each node, index of next log entry to send
        self.match_index: Dict[str, int] = {}  # For each node, highest log entry known to be replicated
        
        # Timers
        self.election_timeout_range = election_timeout_range
        self.heartbeat_interval = heartbeat_interval
        self.election_timer: Optional[asyncio.TimerHandle] = None
        self.heartbeat_timer: Optional[asyncio.TimerHandle] = None
        
        # Tasks
        self.election_task: Optional[asyncio.Task] = None
        self.heartbeat_task: Optional[asyncio.Task] = None
        
    def reset_election_timer(self) -> None:
        """Reset the election timer."""
        if self.election_timer:
            self.election_timer.cancel()
        
        timeout = random.uniform(*self.election_timeout_range)
        loop = asyncio.get_event_loop()
        self.election_timer = loop.call_later(timeout, self.start_election)
        
    def start_election(self) -> None:
        """Start a new election."""
        logger.info(f"Node {self.node_id} starting election for term {self.current_term + 1}")
        
        self.state = RaftState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        votes_received = 1
        
        # Send RequestVote RPCs to all other nodes
        for node_id, node_state in self.cluster_node.cluster_nodes.items():
            if node_id != self.node_id:
                asyncio.create_task(self.send_request_vote(node_id, votes_received))
        
        # Reset election timer
        self.reset_election_timer()
        
    async def send_request_vote(self, node_id: str, votes_received: int) -> None:
        """Send RequestVote RPC to a node."""
        try:
            # Get the connection to the node
            if node_id not in self.cluster_node.node_connections:
                return
            
            conn = self.cluster_node.node_connections[node_id]
            
            # Get last log index and term
            last_log_index = len(self.log) - 1
            last_log_term = self.log[last_log_index]["term"] if last_log_index >= 0 else 0
            
            # Send RequestVote RPC
            await conn.send(json.dumps({
                "type": "raft_request_vote",
                "term": self.current_term,
                "candidate_id": self.node_id,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term
            }))
            
        except Exception as e:
            logger.error(f"Failed to send RequestVote to {node_id}: {e}")
            
    async def handle_request_vote(self, data: Dict[str, Any]) -> None:
        """Handle RequestVote RPC."""
        term = data["term"]
        candidate_id = data["candidate_id"]
        last_log_index = data["last_log_index"]
        last_log_term = data["last_log_term"]
        
        # Reply false if term is less than current term
        if term < self.current_term:
            await self.send_request_vote_response(candidate_id, False)
            return
        
        # Update term if needed
        if term > self.current_term:
            self.current_term = term
            self.state = RaftState.FOLLOWER
            self.voted_for = None
            self.reset_election_timer()
        
        # Check if we can vote for this candidate
        can_vote = (self.voted_for is None or self.voted_for == candidate_id)
        
        # Check if candidate's log is at least as up-to-date as ours
        our_last_log_index = len(self.log) - 1
        our_last_log_term = self.log[our_last_log_index]["term"] if our_last_log_index >= 0 else 0
        
        log_up_to_date = False
        if last_log_term > our_last_log_term:
            log_up_to_date = True
        elif last_log_term == our_last_log_term:
            if last_log_index >= our_last_log_index:
                log_up_to_date = True
        
        if can_vote and log_up_to_date:
            self.voted_for = candidate_id
            self.reset_election_timer()
            await self.send_request_vote_response(candidate_id, True)
        else:
            await self.send_request_vote_response(candidate_id, False)
            
    async def send_request_vote_response(self, candidate_id: str, vote_granted: bool) -> None:
        """Send RequestVote response."""
        try:
            if candidate_id not in self.cluster_node.node_connections:
                return
            
            conn = self.cluster_node.node_connections[candidate_id]
            await conn.send(json.dumps({
                "type": "raft_request_vote_response",
                "term": self.current_term,
                "vote_granted": vote_granted
            }))
            
        except Exception as e:
            logger.error(f"Failed to send RequestVoteResponse to {candidate_id}: {e}")
            
    async def handle_request_vote_response(self, data: Dict[str, Any]) -> None:
        """Handle RequestVote response."""
        if self.state != RaftState.CANDIDATE:
            return
        
        term = data["term"]
        vote_granted = data["vote_granted"]
        
        # If term is higher, become follower
        if term > self.current_term:
            self.current_term = term
            self.state = RaftState.FOLLOWER
            self.voted_for = None
            self.reset_election_timer()
            return
        
        if vote_granted:
            # Count votes
            votes_needed = (len(self.cluster_node.cluster_nodes) + 1) // 2 + 1
            # TODO: Implement proper vote counting
            # For now, just check if we have majority
            if len(self.cluster_node.cluster_nodes) + 1 < votes_needed:
                return
            
            # Become leader
            logger.info(f"Node {self.node_id} became leader for term {self.current_term}")
            self.state = RaftState.LEADER
            
            # Initialize leader-specific state
            for node_id in self.cluster_node.cluster_nodes:
                self.next_index[node_id] = len(self.log)
                self.match_index[node_id] = 0
            
            # Start sending heartbeats
            self.start_heartbeat_timer()
            
    def start_heartbeat_timer(self) -> None:
        """Start the heartbeat timer."""
        if self.heartbeat_timer:
            self.heartbeat_timer.cancel()
        
        loop = asyncio.get_event_loop()
        self.heartbeat_timer = loop.call_later(self.heartbeat_interval, self.send_heartbeats)
        
    def send_heartbeats(self) -> None:
        """Send heartbeats to all followers."""
        if self.state != RaftState.LEADER:
            return
        
        for node_id in self.cluster_node.cluster_nodes:
            asyncio.create_task(self.send_append_entries(node_id, is_heartbeat=True))
        
        # Restart heartbeat timer
        self.start_heartbeat_timer()
        
    async def send_append_entries(self, node_id: str, is_heartbeat: bool = False) -> None:
        """Send AppendEntries RPC to a follower."""
        try:
            if node_id not in self.cluster_node.node_connections:
                return
            
            conn = self.cluster_node.node_connections[node_id]
            
            # Get next index for this node
            next_idx = self.next_index.get(node_id, len(self.log))
            
            # Previous log entry
            prev_log_index = next_idx - 1
            prev_log_term = self.log[prev_log_index]["term"] if prev_log_index >= 0 else 0
            
            # Entries to send (empty for heartbeats)
            entries = self.log[next_idx:] if not is_heartbeat else []
            
            await conn.send(json.dumps({
                "type": "raft_append_entries",
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries,
                "leader_commit": self.commit_index
            }))
            
        except Exception as e:
            logger.error(f"Failed to send AppendEntries to {node_id}: {e}")
            
    async def handle_append_entries(self, data: Dict[str, Any]) -> None:
        """Handle AppendEntries RPC."""
        term = data["term"]
        leader_id = data["leader_id"]
        prev_log_index = data["prev_log_index"]
        prev_log_term = data["prev_log_term"]
        entries = data["entries"]
        leader_commit = data["leader_commit"]
        
        # Reply false if term is less than current term
        if term < self.current_term:
            await self.send_append_entries_response(leader_id, False)
            return
        
        # Update term and become follower
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        
        self.state = RaftState.FOLLOWER
        self.reset_election_timer()
        
        # Check if log contains entry at prev_log_index with prev_log_term
        log_ok = False
        if prev_log_index == -1:
            log_ok = True
        elif prev_log_index < len(self.log):
            if self.log[prev_log_index]["term"] == prev_log_term:
                log_ok = True
        
        if not log_ok:
            await self.send_append_entries_response(leader_id, False)
            return
        
        # Append entries
        for i, entry in enumerate(entries):
            log_index = prev_log_index + 1 + i
            if log_index < len(self.log):
                if self.log[log_index]["term"] != entry["term"]:
                    # Delete conflicting entries and all that follow
                    del self.log[log_index:]
            if log_index >= len(self.log):
                # Append new entry
                self.log.append(entry)
        
        # Update commit index
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log) - 1)
            # Apply committed entries
            await self.apply_committed_entries()
        
        await self.send_append_entries_response(leader_id, True)
        
    async def send_append_entries_response(self, leader_id: str, success: bool) -> None:
        """Send AppendEntries response."""
        try:
            if leader_id not in self.cluster_node.node_connections:
                return
            
            conn = self.cluster_node.node_connections[leader_id]
            await conn.send(json.dumps({
                "type": "raft_append_entries_response",
                "term": self.current_term,
                "success": success,
                "match_index": len(self.log) - 1
            }))
            
        except Exception as e:
            logger.error(f"Failed to send AppendEntriesResponse to {leader_id}: {e}")
            
    async def handle_append_entries_response(self, data: Dict[str, Any]) -> None:
        """Handle AppendEntries response."""
        if self.state != RaftState.LEADER:
            return
        
        term = data["term"]
        success = data["success"]
        match_index = data["match_index"]
        
        # Update term if needed
        if term > self.current_term:
            self.current_term = term
            self.state = RaftState.FOLLOWER
            self.voted_for = None
            self.reset_election_timer()
            return
        
        # Handle response
        # TODO: Implement proper next_index and match_index updates
        
    async def apply_committed_entries(self) -> None:
        """Apply committed log entries to the state machine."""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            # Apply entry to the state machine
            logger.debug(f"Applying log entry {self.last_applied}: {entry}")
            # TODO: Implement state machine application
            
    async def start(self) -> None:
        """Start the Raft node."""
        # Reset election timer
        self.reset_election_timer()
        logger.info(f"Raft node {self.node_id} started as {self.state}")
        
    async def stop(self) -> None:
        """Stop the Raft node."""
        if self.election_timer:
            self.election_timer.cancel()
        
        if self.heartbeat_timer:
            self.heartbeat_timer.cancel()
        
        if self.election_task:
            self.election_task.cancel()
            try:
                await self.election_task
            except asyncio.CancelledError:
                pass
        
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
            try:
                await self.heartbeat_task
            except asyncio.CancelledError:
                pass
        
        logger.info(f"Raft node {self.node_id} stopped")
