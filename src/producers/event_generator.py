"""
Event Generator - Produces mock user events to Kafka
Simulates realistic user behavior patterns with various event types.
"""
import json
import time
import random
import uuid
from datetime import datetime
from typing import Dict, List
from kafka import KafkaProducer
from kafka.errors import KafkaError
import yaml
import logging
from pathlib import Path
import os

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventGenerator:
    """Generates realistic mock events and sends them to Kafka"""
    
    EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search", "logout"]
    DEVICE_TYPES = ["desktop", "mobile", "tablet"]
    COUNTRIES = ["US", "UK", "CA", "DE", "FR", "JP", "AU", "IN", "BR", "MX"]
    PAGES = [
        "/home", "/products", "/product/123", "/cart", 
        "/checkout", "/account", "/search", "/help"
    ]
    
    def __init__(self, config_path: str):
        with open(config_path, 'r') as f:
            self.config = yaml.safe_load(f)
        
        self.producer = self._create_producer()
        self.topic = self.config['kafka']['topics']['events']
        self.user_sessions = {}  # Track user sessions
        
    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with retry logic"""
        kafka_config = self.config['kafka']
        
        return KafkaProducer(
            bootstrap_servers=kafka_config['bootstrap_servers'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3,
            max_in_flight_requests_per_connection=1,
            compression_type='gzip'
        )
    
    def _get_or_create_session(self, user_id: str) -> str:
        """Get existing session or create new one for user"""
        # 20% chance to start new session
        if user_id not in self.user_sessions or random.random() < 0.2:
            self.user_sessions[user_id] = str(uuid.uuid4())
        
        return self.user_sessions[user_id]
    
    def generate_event(self, user_id: str = None) -> Dict:
        """Generate a single realistic event"""
        if user_id is None:
            user_id = f"user_{random.randint(1, 1000)}"
        
        session_id = self._get_or_create_session(user_id)
        event_type = random.choices(
            self.EVENT_TYPES,
            weights=[40, 30, 10, 5, 10, 5]  # More page_views, fewer purchases
        )[0]
        
        # Generate realistic value based on event type
        if event_type == "purchase":
            value = round(random.uniform(10.0, 500.0), 2)
        elif event_type == "add_to_cart":
            value = round(random.uniform(5.0, 200.0), 2)
        else:
            value = round(random.uniform(0.0, 10.0), 2)
        
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": user_id,
            "event_type": event_type,
            "timestamp": int(datetime.now().timestamp() * 1000),
            "page_url": random.choice(self.PAGES),
            "session_id": session_id,
            "device_type": random.choice(self.DEVICE_TYPES),
            "country": random.choice(self.COUNTRIES),
            "value": value
        }
        
        return event
    
    def send_event(self, event: Dict) -> bool:
        """Send event to Kafka with error handling"""
        try:
            future = self.producer.send(self.topic, value=event)
            future.get(timeout=10)  # Block until sent
            return True
        except KafkaError as e:
            logger.error(f"Failed to send event: {e}")
            return False
    
    def generate_user_journey(self, user_id: str):
        """Generate a realistic user journey (multiple related events)"""
        journey = [
            "page_view",  # Start with page view
            "page_view",
            "click",
            "page_view",
            "search",
            "page_view",
        ]
        
        # 30% chance to add to cart
        if random.random() < 0.3:
            journey.extend(["add_to_cart", "page_view"])
            
            # 50% chance to purchase if added to cart
            if random.random() < 0.5:
                journey.extend(["click", "purchase"])
        
        # Send events with realistic delays
        for event_type in journey:
            event = self.generate_event(user_id)
            event["event_type"] = event_type
            
            if self.send_event(event):
                logger.debug(f"Sent {event_type} event for {user_id}")
            
            time.sleep(random.uniform(0.5, 2.0))  # Realistic delay between events
    
    def run_continuous(self, events_per_second: int = 10, duration: int = None):
        """
        Generate events continuously at specified rate
        
        Args:
            events_per_second: Target event generation rate
            duration: Optional duration in seconds (None for infinite)
        """
        logger.info(f"Starting event generation at {events_per_second} events/sec")
        
        start_time = time.time()
        events_sent = 0
        failed_events = 0
        
        try:
            while True:
                batch_start = time.time()
                
                # Generate batch of events
                for _ in range(events_per_second):
                    # 20% chance to generate user journey, otherwise single event
                    if random.random() < 0.2:
                        user_id = f"user_{random.randint(1, 500)}"
                        # Send journey asynchronously
                        event = self.generate_event(user_id)
                    else:
                        event = self.generate_event()
                    
                    if self.send_event(event):
                        events_sent += 1
                    else:
                        failed_events += 1
                
                # Log stats every 10 seconds
                if events_sent % (events_per_second * 10) == 0:
                    elapsed = time.time() - start_time
                    rate = events_sent / elapsed
                    logger.info(
                        f"Sent: {events_sent}, Failed: {failed_events}, "
                        f"Rate: {rate:.2f} events/sec"
                    )
                
                # Check duration
                if duration and (time.time() - start_time) >= duration:
                    break
                
                # Sleep to maintain rate
                batch_duration = time.time() - batch_start
                sleep_time = max(0, 1.0 - batch_duration)
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logger.info("Stopping event generation...")
        finally:
            self.producer.flush()
            self.producer.close()
            
            total_time = time.time() - start_time
            logger.info(
                f"Generation complete. Total events: {events_sent}, "
                f"Failed: {failed_events}, "
                f"Average rate: {events_sent / total_time:.2f} events/sec"
            )
    
    def generate_spike(self, duration: int = 60, multiplier: int = 5):
        """Generate a traffic spike for testing"""
        logger.info(f"Generating traffic spike (x{multiplier}) for {duration}s")
        self.run_continuous(
            events_per_second=10 * multiplier,
            duration=duration
        )


if __name__ == "__main__":
    config_path = os.path.join(
        Path(__file__).parent.parent.parent,
        "config",
        "pipeline_config.yaml"
    )
    
    generator = EventGenerator(config_path)
    
    # Run with 10 events per second (adjust as needed)
    generator.run_continuous(events_per_second=10)
