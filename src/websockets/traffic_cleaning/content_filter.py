"""Content filter for WebSocket traffic."""

import logging
import re
import string
from typing import Dict, Any, List, Tuple, Optional
from dataclasses import dataclass
from collections import deque

logger = logging.getLogger("websockets.traffic_cleaning.content_filter")


@dataclass
class ContentMatch:
    """Represents a content match result."""
    keyword: str
    category: str
    start: int
    end: int


@dataclass
class FilterResult:
    """Represents a content filter result."""
    is_filtered: bool
    action: Optional[str]  # intercept, replace, mark
    matches: List[ContentMatch]
    processed_message: Optional[str]


class ACNode:
    """AC automaton node."""
    def __init__(self):
        self.children: Dict[str, ACNode] = {}  # char -> ACNode
        self.failure: Optional[ACNode] = None  # Failure link
        self.output: List[Tuple[str, str]] = []  # List of (keyword, category)


class ContentFilter:
    """
    Content filter that uses:
    1. AC automaton for fast multi-pattern matching
    2. Regex rules for complex pattern matching
    3. Context analysis to reduce false positives
    """
    
    def __init__(self):
        self.root = ACNode()
        self.keywords: set[Tuple[str, str]] = set()  # (keyword, category)
        self.regex_rules: List[Tuple[re.Pattern, str]] = []  # (regex, category)
        self.is_automaton_built = False
        self.default_action = "intercept"
    
    def add_keyword(self, keyword: str, category: str = "default") -> None:
        """
        Add a keyword to the filter.
        
        Args:
            keyword: Keyword to add
            category: Keyword category
        """
        if keyword and len(keyword.strip()) > 0:
            self.keywords.add((keyword.strip(), category))
            self.is_automaton_built = False
            logger.info(f"Added keyword: {keyword.strip()} (category: {category})")
    
    def add_regex_rule(self, regex: str, category: str = "default") -> None:
        """
        Add a regex rule to the filter.
        
        Args:
            regex: Regex pattern
            category: Rule category
        """
        try:
            compiled_regex = re.compile(regex)
            self.regex_rules.append((compiled_regex, category))
            logger.info(f"Added regex rule: {regex} (category: {category})")
        except re.error as e:
            logger.error(f"Invalid regex rule: {regex} - {e}")
    
    def build_automaton(self) -> None:
        """Build the AC automaton from keywords."""
        if self.is_automaton_built:
            return
        
        # Step 1: Build the trie structure
        for keyword, category in self.keywords:
            node = self.root
            for char in keyword:
                if char not in node.children:
                    node.children[char] = ACNode()
                node = node.children[char]
            # Add the keyword to the output list of the terminal node
            node.output.append((keyword, category))
        
        # Step 2: Build failure links using BFS
        queue = deque()
        
        # Initialize failure links for root's children
        for child in self.root.children.values():
            child.failure = self.root
            queue.append(child)
        
        while queue:
            current_node = queue.popleft()
            
            for char, child in current_node.children.items():
                # Find the failure node for current child
                failure_node = current_node.failure
                while failure_node and char not in failure_node.children:
                    failure_node = failure_node.failure
                
                child.failure = failure_node.children[char] if (failure_node and char in failure_node.children) else self.root
                
                # Merge output from failure node to support suffix matching
                child.output += child.failure.output
                
                queue.append(child)
        
        self.is_automaton_built = True
        logger.info(f"Built AC automaton with {len(self.keywords)} keywords")
    
    def check_message(self, message: str | bytes, action: Optional[str] = None) -> FilterResult:
        """
        Check a message for filtered content.
        
        Args:
            message: Message to check (string or bytes)
            action: Action to take (intercept, replace, mark). Uses default if None.
            
        Returns:
            Filter result
        """
        if isinstance(message, bytes):
            # Convert bytes to string (ignore errors)
            message = message.decode('utf-8', errors='ignore')
        
        if not self.is_automaton_built:
            self.build_automaton()
        
        action = action or self.default_action
        matches: List[ContentMatch] = []
        node = self.root
        
        # Step 1: AC automaton keyword matching
        for i, char in enumerate(message):
            # Traverse failure links until we find a match or reach root
            while node and char not in node.children:
                node = node.failure
            
            if not node:
                node = self.root
                continue
            
            node = node.children[char]
            
            # Collect all matched keywords
            if node.output:
                for keyword, category in node.output:
                    start = i - len(keyword) + 1
                    end = i + 1
                    
                    # Check word boundaries to reduce false positives
                    if self._is_word_boundary(message, start, end):
                        matches.append(ContentMatch(
                            keyword=keyword,
                            category=category,
                            start=start,
                            end=end
                        ))
        
        # Step 2: Regex pattern matching
        for regex, category in self.regex_rules:
            for match in regex.finditer(message):
                matches.append(ContentMatch(
                    keyword=match.group(),
                    category=category,
                    start=match.start(),
                    end=match.end()
                ))
        
        # Step 3: Remove duplicate matches
        unique_matches = self._remove_duplicates(matches)
        
        if unique_matches:
            processed_message = message
            
            if action == "replace":
                # Replace matched keywords with asterisks
                processed_message = self._replace_keywords(message, unique_matches)
            elif action == "intercept":
                processed_message = None
            
            logger.info(f"Filtered message: action={action}, matches={len(unique_matches)}, content={message[:50]}...")
            
            return FilterResult(
                is_filtered=True,
                action=action,
                matches=unique_matches,
                processed_message=processed_message
            )
        
        # No filtered content found
        return FilterResult(
            is_filtered=False,
            action=None,
            matches=[],
            processed_message=message
        )
    
    def _is_word_boundary(self, message: str, start: int, end: int) -> bool:
        """
        Check if a match is at a word boundary to reduce false positives.
        
        Args:
            message: Message string
            start: Match start index
            end: Match end index
            
        Returns:
            True if at word boundary, False otherwise
        """
        # Check start boundary
        start_boundary = start == 0 or message[start-1] in string.whitespace or message[start-1] in string.punctuation
        
        # Check end boundary
        end_boundary = end == len(message) or message[end] in string.whitespace or message[end] in string.punctuation
        
        return start_boundary and end_boundary
    
    def _remove_duplicates(self, matches: List[ContentMatch]) -> List[ContentMatch]:
        """
        Remove duplicate or overlapping matches.
        
        Args:
            matches: List of matches
            
        Returns:
            List of unique matches
        """
        if not matches:
            return []
        
        # Sort matches by start index, then by length descending
        sorted_matches = sorted(matches, key=lambda x: (x.start, -len(x.keyword)))
        unique_matches = [sorted_matches[0]]
        
        for current in sorted_matches[1:]:
            last = unique_matches[-1]
            
            # Check if current match overlaps with last match
            if current.start >= last.end:
                unique_matches.append(current)
            else:
                # Keep the longer match
                if len(current.keyword) > len(last.keyword):
                    unique_matches[-1] = current
        
        return unique_matches
    
    def _replace_keywords(self, message: str, matches: List[ContentMatch]) -> str:
        """
        Replace matched keywords with asterisks.
        
        Args:
            message: Original message
            matches: List of matches
            
        Returns:
            Message with keywords replaced
        """
        if not matches:
            return message
        
        # Sort matches by start index in reverse order
        sorted_matches = sorted(matches, key=lambda x: x.start, reverse=True)
        message_list = list(message)
        
        for match in sorted_matches:
            # Replace with asterisks
            for i in range(match.start, match.end):
                message_list[i] = "*"
        
        return "".join(message_list)
    
    def update_keywords(self, keywords: List[Tuple[str, str]]) -> None:
        """
        Update all keywords in the filter.
        
        Args:
            keywords: List of (keyword, category) tuples
        """
        self.keywords = set(keywords)
        self.is_automaton_built = False
        logger.info(f"Updated keywords: {len(keywords)} keywords added")
    
    def update_regex_rules(self, rules: List[Tuple[str, str]]) -> None:
        """
        Update all regex rules in the filter.
        
        Args:
            rules: List of (regex, category) tuples
        """
        self.regex_rules.clear()
        for regex, category in rules:
            self.add_regex_rule(regex, category)
    
    def set_default_action(self, action: str) -> None:
        """
        Set the default action for filtered messages.
        
        Args:
            action: Default action (intercept, replace, mark)
        """
        if action in ["intercept", "replace", "mark"]:
            self.default_action = action
            logger.info(f"Set default action to: {action}")
        else:
            logger.warning(f"Invalid default action: {action}")
    
    def get_filter_status(self) -> Dict[str, Any]:
        """
        Get the current filter status.
        
        Returns:
            Filter status information
        """
        return {
            "keyword_count": len(self.keywords),
            "regex_rule_count": len(self.regex_rules),
            "automaton_built": self.is_automaton_built,
            "default_action": self.default_action
        }
