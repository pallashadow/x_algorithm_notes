# This module is based on author_loader_rds.py, but synchronizes data from Kafka.
# It builds a class that listens to user post-publish events from the Kafka stream
# and frequently consolidates them into memory for get_authors_posts reads.

import asyncio
import json
from typing import Optional

from redis.asyncio import Redis
from confluent_kafka import Consumer, KafkaError, KafkaException

from thunder_redis_py.utils import (
    AuthorsKafkaCacheConfig, 
    Logger, 
    PostInfo, 
    PostInfoKafka, 
)

class AuthorsKafkaCacheLoader:
    """
    Load author post data from memory cache.
    """
    async def __init__(
        self, 
        redis_client: Redis, 
        kafka_bootstrap_servers: str,
        kafka_topic: str,
        kafka_group_id: str,
        config: AuthorsKafkaCacheConfig,
        logger: Logger | None = None,
    ):
        self.redis_client = redis_client
        self._cache = AuthorsKafkaCache(
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            kafka_topic=kafka_topic,
            kafka_group_id=kafka_group_id,
            config=config,
            logger=logger,
        )
        await self._cache.start_consumer()
        self._logger = logger if logger is not None else Logger("thunder_redis_py.kafka_cache_loader")
        
    async def aclose(self) -> None:
        """
        Stop Kafka consumer and cleanup.
        """
        await self._cache.aclose()
        await self.redis_client.aclose()
    
    async def get_authors_posts(
        self, 
        oids: list[str], 
        pids_block: set[str], 
        limit_total_candidates: bool = True
    ) -> list[PostInfo]:
        """
        Get author posts from memory cache.
        """
        post_infos_kfk = await self._cache.get_authors_posts(
            oids, 
            pids_block, 
            limit_total_candidates
        )
        
        post_infos = []
        for post_info_kfk in post_infos_kfk:
            score = 0
            act_type = self.config.THUNDER_ACT_TYPE
            post_info = PostInfo(
                pid=post_info_kfk.pid,
                oid=post_info_kfk.oid,
                score=score,
                act_type= act_type,
            )
            post_infos.append(post_info)
        return post_infos
    
    
    
class AuthorsKafkaCache:
    """
    In-memory cache for author post data, synchronized from Kafka stream in real-time.
    Listens to Kafka stream for user post publishing events and maintains memory cache.
    
    Usage:
        - Initialize the cache (does not start synchronization automatically)
        - Call start_consumer() to begin continuous synchronization from Kafka
        - Once started, the cache will continuously consume messages and update memory
        - Call aclose() to stop synchronization and cleanup resources
        - Use get_authors_posts() to read from the in-memory cache
    
    Note:
        This class does NOT automatically start synchronization on initialization.
        You must explicitly call start_consumer() to begin consuming from Kafka.
        Once started, it will run continuously until aclose() is called.
    """

    def __init__(
        self,
        kafka_bootstrap_servers: str,
        kafka_topic: str,
        kafka_group_id: str,
        config: AuthorsKafkaCacheConfig,
        logger: Logger | None = None,
    ):
        """
        Initialize Kafka consumer and in-memory data state.
        
        Note: This constructor does NOT start synchronization automatically.
        You must call start_consumer() after initialization to begin consuming
        messages from Kafka.
        
        Args:
            kafka_bootstrap_servers: Kafka broker addresses (comma-separated)
            kafka_topic: Kafka topic to consume post events from
            kafka_group_id: Kafka consumer group ID
            config: AuthorsCacheConfig instance
            logger: Optional Logger instance
        """
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.kafka_group_id = kafka_group_id
        self.config = config
        self.logger = logger if logger is not None else Logger("thunder_redis_py.kafka_loader")
        
        # In-memory cache: oid -> list[PostInfoKafka]
        self._memory_data: dict[str, list[PostInfoKafka]] = {}
        
        # Kafka consumer (will be initialized in start_consumer)
        self._consumer: Optional[Consumer] = None
        self._consumer_task: Optional[asyncio.Task] = None
        self._running = False

    async def start_consumer(self) -> None:
        """
        Start Kafka consumer in background task.
        
        This method starts a continuous synchronization loop that will:
        - Poll Kafka for new messages indefinitely
        - Update the in-memory cache as messages arrive
        - Run until aclose() is called
        
        The consumer runs in a background asyncio task and does not block.
        Once started, it will continue consuming messages until explicitly stopped.
        """
        if self._running:
            return
        
        # Create confluent_kafka consumer configuration
        conf = {
            'bootstrap.servers': self.kafka_bootstrap_servers,
            'group.id': self.kafka_group_id,
            'auto.offset.reset': 'latest',  # Start from latest messages
            'enable.auto.commit': True,
        }
        
        self._consumer = Consumer(conf)
        self._consumer.subscribe([self.kafka_topic])
        
        self._running = True
        self._consumer_task = asyncio.create_task(self._consume_loop())
        self.logger.info(f"Kafka consumer started for topic: {self.kafka_topic}")

    async def _consume_loop(self) -> None:
        """
        Main loop to consume messages from Kafka and update memory cache.
        
        This is a continuous loop that runs while self._running is True.
        It polls Kafka for messages every 1 second and processes them to update
        the in-memory cache. The loop will continue indefinitely until aclose()
        sets self._running to False.
        """
        try:
            while self._running:
                # Poll for messages (run in thread pool since confluent_kafka is synchronous)
                try:
                    msg = await asyncio.to_thread(self._consumer.poll, timeout=1.0)
                    
                    if msg is None:
                        continue
                    
                    if msg.error():
                        error_code = msg.error().code()
                        # KafkaError._PARTITION_EOF indicates end of partition, which is normal
                        if error_code == KafkaError._PARTITION_EOF:
                            # End of partition event - not an error
                            continue
                        else:
                            self.logger.error(f"Kafka consumer error: {msg.error()}", exc_info=True)
                            continue
                    
                    # Parse message value
                    try:
                        if msg.value():
                            message_data = json.loads(msg.value().decode('utf-8'))
                            await self._process_kdf_msg(message_data)
                    except Exception as e:
                        self.logger.error(f"Error processing Kafka message: {e}", exc_info=True)
                        
                except KafkaException as e:
                    self.logger.error(f"Kafka exception: {e}", exc_info=True)
                    await asyncio.sleep(1.0)  # Wait before retrying
                except Exception as e:
                    self.logger.error(f"Unexpected error in consume loop: {e}", exc_info=True)
                    await asyncio.sleep(1.0)  # Wait before retrying
        except Exception as e:
            self.logger.error(f"Fatal error in consume loop: {e}", exc_info=True)
        finally:
            self._running = False

    async def _process_kdf_msg(
        self, 
        message_data: dict
    ) -> None:
        """
        Process a single Kafka message containing post publishing event.
        
        Expected message format:
        {
            "oid": "author_id",
            "pid": "post_id",
            "cdate": 1234567890
        }
        ignore other fields
        """
        if not message_data or not isinstance(message_data, dict):
            return
        
        oid = message_data.get("oid")
        pid = message_data.get("pid")
        cdate = message_data.get("cdate")
        
        if not oid or not pid:
            return
        
        act_type = self.config.THUNDER_ACT_TYPE
        
        # Update memory cache for this author
        if oid not in self._memory_data:
            # New author, create entry (with simple capacity check)
            capacity = self.config.MAX_AUTHOR_CACHED
            if capacity > 0 and len(self._memory_data) >= capacity:
                # Simple eviction: remove first entry
                if self._memory_data:
                    first_oid = next(iter(self._memory_data))
                    del self._memory_data[first_oid]
            
            if capacity <= 0 or len(self._memory_data) < capacity:
                self._memory_data[oid] = [PostInfoKafka(pid=pid, oid=oid, cdate=cdate)]
        else:
            # Existing author, update posts list
            posts = self._memory_data[oid].copy()
            
            # Check if post already exists
            existing_pid_indices = [i for i, p in enumerate(posts) if p.pid == pid]
            if existing_pid_indices:
                # Update existing post score
                for idx in existing_pid_indices:
                    posts[idx] = PostInfoKafka(pid=pid, oid=oid, score=float(score), act_type=act_type)
            else:
                # Add new post at the beginning (most recent first)
                posts.insert(0, PostInfoKafka(pid=pid, oid=oid, score=float(score), act_type=act_type))
            
            # Limit posts per author
            max_oid_pubs = self.config.THUNDER_MAX_OID_PUBS
            if len(posts) > max_oid_pubs:
                posts = posts[:max_oid_pubs]
            
            # Update cache entry
            self._memory_data[oid] = posts

    async def aclose(self) -> None:
        """
        Stop Kafka consumer and cleanup.
        
        This method stops the continuous synchronization loop by setting
        self._running to False, which causes _consume_loop() to exit.
        After stopping, it cleans up the consumer connection and clears
        the in-memory cache.
        """
        self._running = False
        if self._consumer_task:
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass
        
        if self._consumer:
            # Close consumer in thread pool since it's synchronous
            await asyncio.to_thread(self._consumer.close)
        
        self._memory_data.clear()
        self.logger.info("Kafka consumer stopped")

    async def get_authors_posts(
        self, oids: list[str], 
        pids_block: set[str] | None = None,
    ) -> list[PostInfoKafka]:
        """
        Main entrypoint: read from memory cache.
        
        Args:
            oids: List of author IDs to get posts for
            pids_block: Optional set of post IDs to filter out
            
        Returns:
            List of PostInfo objects
        """
        if not oids:
            return []
        
        if not self.config.THUNDER_USE_HOT_AUTHORS_CACHE:
            # If cache is disabled, return empty (Kafka loader only works with cache)
            return []
        
        all_posts: list[PostInfoKafka] = []
        
        for oid in oids:
            posts = self._memory_data.get(oid)
            if posts:
                all_posts.extend(posts)
        
        # Filter blocked posts
        if pids_block:
            all_posts = [post for post in all_posts if post.pid not in pids_block]
        
        # Limit total candidates
        limit_total_candidates = self.config.THUNDER_KFKCACHE_MAX_CANDIDATES
        if len(all_posts) > limit_total_candidates:
            all_posts = all_posts[:limit_total_candidates]
        
        return all_posts
