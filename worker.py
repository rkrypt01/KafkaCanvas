import json
import time
import base64
import numpy as np
import cv2
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
import socket
import threading
from io import BytesIO
from PIL import Image
import sys
import logging

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BROKER = '10.15.43.81:9092'
TASKS_TOPIC = 'tasks'
RESULTS_TOPIC = 'results'
HEARTBEATS_TOPIC = 'heartbeats'
CONSUMER_GROUP = 'image-workers'

# Get worker ID from hostname or IP
WORKER_ID = socket.gethostname()

class ImageWorker:
    def __init__(self):
        logger.info(f"Initializing Worker {WORKER_ID}")
        
        # Kafka Consumer Configuration with better settings
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_BROKER,
            'group.id': CONSUMER_GROUP,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit for reliability
            'max.partition.fetch.bytes': 10485760,
            'session.timeout.ms': 30000,  # 30 seconds
            'heartbeat.interval.ms': 3000,  # 3 seconds
            'max.poll.interval.ms': 300000,  # 5 minutes
            'client.id': WORKER_ID
        })
        
        # Kafka Producer Configuration with better settings
        self.producer = Producer({
            'bootstrap.servers': KAFKA_BROKER,
            'message.max.bytes': 10485760,
            'acks': 'all',  # Wait for all replicas
            'retries': 5,
            'client.id': f'{WORKER_ID}-producer'
        })
        
        self.running = True
        self.last_heartbeat = 0
        self.processed_count = 0
        
        logger.info(f"Worker {WORKER_ID} initialized successfully")
    
    def apply_sepia_filter(self, image_array):
        """Apply sepia filter to image"""
        # Sepia transformation matrix
        sepia_filter = np.array([
            [0.393, 0.769, 0.189],
            [0.349, 0.686, 0.168],
            [0.272, 0.534, 0.131]
        ])
        
        # Apply the sepia effect
        sepia_image = cv2.transform(image_array, sepia_filter)
        
        # Clip values to valid range
        sepia_image = np.clip(sepia_image, 0, 255).astype(np.uint8)
        
        return sepia_image
    
    def process_tile(self, tile_data):
        """Process a single image tile"""
        try:
            # Decode base64 image
            img_bytes = base64.b64decode(tile_data['image_data'])
            img_array = np.frombuffer(img_bytes, dtype=np.uint8)
            img = cv2.imdecode(img_array, cv2.IMREAD_COLOR)
            
            if img is None:
                raise ValueError("Failed to decode image")
            
            logger.debug(f"Processing tile shape: {img.shape}")
            
            # Apply sepia filter
            processed_img = self.apply_sepia_filter(img)
            
            # Encode back to base64
            _, buffer = cv2.imencode('.png', processed_img)
            processed_base64 = base64.b64encode(buffer).decode('utf-8')
            
            return processed_base64
        
        except Exception as e:
            logger.error(f"Error processing tile: {e}", exc_info=True)
            return None
    
    def send_heartbeat(self):
        """Send heartbeat message"""
        try:
            heartbeat_msg = {
                'worker_id': WORKER_ID,
                'timestamp': time.time(),
                'status': 'active',
                'processed_count': self.processed_count
            }
            
            self.producer.produce(
                HEARTBEATS_TOPIC,
                key=WORKER_ID.encode('utf-8'),
                value=json.dumps(heartbeat_msg).encode('utf-8'),
                callback=self.delivery_report
            )
            self.producer.poll(0)  # Trigger callbacks
            
            self.last_heartbeat = time.time()
            logger.debug(f"Heartbeat sent: {self.processed_count} tasks processed")
            
        except Exception as e:
            logger.error(f"Error sending heartbeat: {e}")
    
    def delivery_report(self, err, msg):
        """Callback for message delivery reports"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')
    
    def send_result(self, result):
        """Send result with retry logic"""
        max_retries = 3
        retry_count = 0
        
        while retry_count < max_retries:
            try:
                self.producer.produce(
                    RESULTS_TOPIC,
                    key=result['job_id'].encode('utf-8'),
                    value=json.dumps(result).encode('utf-8'),
                    callback=self.delivery_report
                )
                
                # Wait for message to be delivered
                self.producer.flush(timeout=10)
                logger.info(f"Result sent successfully for tile {result['tile_id']}")
                return True
                
            except Exception as e:
                retry_count += 1
                logger.warning(f"Failed to send result (attempt {retry_count}/{max_retries}): {e}")
                time.sleep(1)
        
        logger.error(f"Failed to send result for tile {result['tile_id']} after {max_retries} attempts")
        return False
    
    def start(self):
        """Start the worker"""
        try:
            # Subscribe to tasks topic
            self.consumer.subscribe([TASKS_TOPIC])
            logger.info(f"Worker {WORKER_ID} subscribed to {TASKS_TOPIC}")
            
            # Send initial heartbeat
            self.send_heartbeat()
            
            logger.info(f"Worker {WORKER_ID} started. Waiting for tasks...")
            
            while self.running:
                # Send heartbeat every 5 seconds
                if time.time() - self.last_heartbeat >= 5:
                    self.send_heartbeat()
                
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Reached end of partition {msg.partition()}")
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                
                # Process message
                try:
                    task_data = json.loads(msg.value().decode('utf-8'))
                    job_id = task_data['job_id']
                    tile_id = task_data['tile_id']
                    
                    logger.info(f"[{WORKER_ID}] Processing tile {tile_id} from job {job_id}")
                    
                    start_time = time.time()
                    
                    # Process the tile
                    processed_image = self.process_tile(task_data)
                    
                    if processed_image:
                        processing_time = time.time() - start_time
                        
                        # Prepare result
                        result = {
                            'job_id': job_id,
                            'tile_id': tile_id,
                            'row': task_data['row'],
                            'col': task_data['col'],
                            'image_data': processed_image,
                            'worker_id': WORKER_ID,
                            'processing_time': processing_time
                        }
                        
                        # Send result with retry
                        if self.send_result(result):
                            # Only commit offset after successful result delivery
                            self.consumer.commit(asynchronous=False)
                            self.processed_count += 1
                            logger.info(f"[{WORKER_ID}] Completed tile {tile_id} in {processing_time:.2f}s (Total: {self.processed_count})")
                        else:
                            logger.error(f"Failed to send result for tile {tile_id}, not committing offset")
                    else:
                        logger.error(f"Failed to process tile {tile_id}")
                        # Don't commit offset if processing failed
                
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to decode message: {e}")
                    self.consumer.commit(asynchronous=False)  # Skip bad message
                    
                except Exception as e:
                    logger.error(f"Error processing message: {e}", exc_info=True)
                    # Don't commit offset on processing error
        
        except KeyboardInterrupt:
            logger.info("\nShutting down worker...")
        
        except Exception as e:
            logger.error(f"Fatal error in worker: {e}", exc_info=True)
        
        finally:
            self.shutdown()
    
    def shutdown(self):
        """Cleanup and shutdown"""
        logger.info("Shutting down worker...")
        self.running = False
        
        try:
            # Send final heartbeat with inactive status
            heartbeat_msg = {
                'worker_id': WORKER_ID,
                'timestamp': time.time(),
                'status': 'inactive',
                'processed_count': self.processed_count
            }
            
            self.producer.produce(
                HEARTBEATS_TOPIC,
                key=WORKER_ID.encode('utf-8'),
                value=json.dumps(heartbeat_msg).encode('utf-8')
            )
            self.producer.flush(timeout=5)
            
        except Exception as e:
            logger.error(f"Error sending shutdown heartbeat: {e}")
        
        # Close consumer and producer
        try:
            self.consumer.close()
            logger.info("Consumer closed")
        except Exception as e:
            logger.error(f"Error closing consumer: {e}")
        
        logger.info(f"Worker {WORKER_ID} stopped. Processed {self.processed_count} tiles.")

if __name__ == "__main__":
    worker = ImageWorker()
    worker.start()