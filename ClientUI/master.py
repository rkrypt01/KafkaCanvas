import json
import time
import base64
import uuid
import numpy as np
import cv2
from confluent_kafka import Producer, Consumer, KafkaError, TopicPartition
import threading
import sqlite3
from datetime import datetime
from io import BytesIO
from PIL import Image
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
TILE_SIZE = 512
DB_PATH = 'image_processing.db'

class MasterNode:
    def __init__(self):
        logger.info("Initializing Master Node")
        
        # Kafka Producer Configuration
        self.producer = Producer({
            'bootstrap.servers': KAFKA_BROKER,
            'message.max.bytes': 10485760,
            'acks': 'all',
            'retries': 5
        })
        
        # Kafka Consumer Configuration for results - UNIQUE GROUP ID
        self.results_consumer = Consumer({
            'bootstrap.servers': KAFKA_BROKER,
            'group.id': f'master-results-{int(time.time())}',  # Unique group ID per session
            'auto.offset.reset': 'latest',  # Only get new results
            'enable.auto.commit': True,
            'max.partition.fetch.bytes': 10485760
        })
        
        # Kafka Consumer Configuration for heartbeats - UNIQUE GROUP ID
        self.heartbeat_consumer = Consumer({
            'bootstrap.servers': KAFKA_BROKER,
            'group.id': f'master-heartbeats-{int(time.time())}',  # Unique group ID per session
            'auto.offset.reset': 'latest',  # Only get new heartbeats
            'enable.auto.commit': True
        })
        
        # Job tracking
        self.active_jobs = {}
        self.active_workers = {}
        self.job_lock = threading.Lock()
        self.worker_lock = threading.Lock()
        
        # Initialize database
        self.init_database()
        
        # Start background threads
        self.running = True
        self.start_background_threads()
        
        logger.info("Master Node initialized")
    
    def init_database(self):
        """Initialize SQLite database for metadata"""
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                original_filename TEXT,
                image_width INTEGER,
                image_height INTEGER,
                tile_size INTEGER,
                total_tiles INTEGER,
                status TEXT,
                created_at TIMESTAMP,
                completed_at TIMESTAMP,
                processing_time REAL
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS tiles (
                tile_id TEXT PRIMARY KEY,
                job_id TEXT,
                row INTEGER,
                col INTEGER,
                worker_id TEXT,
                processing_time REAL,
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )
        ''')
        
        conn.commit()
        conn.close()
        logger.info("Database initialized")
    
    def split_image_into_tiles(self, image_path):
        """Split image into tiles"""
        img = cv2.imread(image_path)
        if img is None:
            raise ValueError("Failed to load image")
        
        height, width = img.shape[:2]
        
        # Validate minimum size
        if width < 1024 or height < 1024:
            raise ValueError(f"Image too small. Minimum size is 1024x1024, got {width}x{height}")
        
        tiles = []
        tile_positions = []
        
        # Calculate number of tiles
        rows = (height + TILE_SIZE - 1) // TILE_SIZE
        cols = (width + TILE_SIZE - 1) // TILE_SIZE
        
        logger.info(f"Image dimensions: {width}x{height}, Grid: {rows}x{cols}, Total tiles: {rows*cols}")
        
        for row in range(rows):
            for col in range(cols):
                y_start = row * TILE_SIZE
                y_end = min(y_start + TILE_SIZE, height)
                x_start = col * TILE_SIZE
                x_end = min(x_start + TILE_SIZE, width)
                
                tile = img[y_start:y_end, x_start:x_end]
                
                # Encode tile to base64
                _, buffer = cv2.imencode('.png', tile)
                tile_base64 = base64.b64encode(buffer).decode('utf-8')
                
                tiles.append(tile_base64)
                tile_positions.append({
                    'row': row,
                    'col': col,
                    'y_start': y_start,
                    'y_end': y_end,
                    'x_start': x_start,
                    'x_end': x_end
                })
        
        return tiles, tile_positions, (height, width), (rows, cols)
    
    def process_image(self, image_path, filename):
        """Process an image by splitting and distributing to workers"""
        job_id = str(uuid.uuid4())
        
        try:
            # Split image into tiles
            tiles, positions, (img_height, img_width), (rows, cols) = self.split_image_into_tiles(image_path)
            total_tiles = len(tiles)
            
            logger.info(f"Job {job_id}: Split {filename} into {total_tiles} tiles ({rows}x{cols})")
            
            # Store job metadata in database
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO jobs (job_id, original_filename, image_width, image_height, 
                                 tile_size, total_tiles, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', (job_id, filename, img_width, img_height, TILE_SIZE, total_tiles, 
                  'processing', datetime.now()))
            conn.commit()
            conn.close()
            
            # Initialize job tracking
            with self.job_lock:
                self.active_jobs[job_id] = {
                    'filename': filename,
                    'total_tiles': total_tiles,
                    'received_tiles': 0,
                    'tiles': {},
                    'positions': positions,
                    'dimensions': (img_height, img_width),
                    'grid_size': (rows, cols),
                    'start_time': time.time(),
                    'status': 'processing'
                }
            
            # Publish tiles as tasks with round-robin partitioning
            published_count = 0
            for idx, (tile_data, pos) in enumerate(zip(tiles, positions)):
                tile_id = f"{job_id}_{idx}"
                
                task = {
                    'job_id': job_id,
                    'tile_id': tile_id,
                    'row': pos['row'],
                    'col': pos['col'],
                    'image_data': tile_data
                }
                
                try:
                    # Use tile_id as key for even distribution across partitions
                    # This ensures round-robin distribution instead of all to one partition
                    self.producer.produce(
                        TASKS_TOPIC,
                        key=tile_id.encode('utf-8'),  # Different key for each tile
                        value=json.dumps(task).encode('utf-8'),
                        partition=-1  # Let Kafka decide partition based on key hash
                    )
                    published_count += 1
                    
                    # Flush every 10 messages to avoid buffer overflow
                    if published_count % 10 == 0:
                        self.producer.flush()
                        
                except Exception as e:
                    logger.error(f"Error publishing task {tile_id}: {e}")
            
            # Final flush to ensure all messages are sent
            self.producer.flush()
            logger.info(f"Job {job_id}: Published {published_count}/{total_tiles} tasks to Kafka")
            
            return job_id
        
        except Exception as e:
            logger.error(f"Error processing image: {e}", exc_info=True)
            return None
    
    def reconstruct_image(self, job_id):
        """Reconstruct image from processed tiles"""
        logger.info(f"Job {job_id}: Starting reconstruction thread")
        
        def do_reconstruction():
            # Wait a moment to ensure all results are processed
            time.sleep(1)
            
            with self.job_lock:
                if job_id not in self.active_jobs:
                    logger.warning(f"Job {job_id} not found in active jobs")
                    return None
                
                job = self.active_jobs[job_id]
                
                if job['received_tiles'] != job['total_tiles']:
                    logger.warning(f"Job {job_id}: Not all tiles received ({job['received_tiles']}/{job['total_tiles']})")
                    return None
                
                height, width = job['dimensions']
                rows, cols = job['grid_size']
                
                logger.info(f"Job {job_id}: Reconstructing image from {len(job['tiles'])} tiles")
                
                # Create empty image canvas
                reconstructed = np.zeros((height, width, 3), dtype=np.uint8)
                
                # Place tiles
                tiles_placed = 0
                for tile_id, tile_data in job['tiles'].items():
                    try:
                        tile_index = int(tile_id.split('_')[-1])
                        pos = job['positions'][tile_index]
                        
                        # Decode tile
                        img_bytes = base64.b64decode(tile_data)
                        img_array = np.frombuffer(img_bytes, dtype=np.uint8)
                        tile_img = cv2.imdecode(img_array, cv2.IMREAD_COLOR)
                        
                        if tile_img is None:
                            logger.error(f"Failed to decode tile {tile_id}")
                            continue
                        
                        # Place in reconstructed image
                        y_start, y_end = pos['y_start'], pos['y_end']
                        x_start, x_end = pos['x_start'], pos['x_end']
                        reconstructed[y_start:y_end, x_start:x_end] = tile_img
                        tiles_placed += 1
                        
                    except Exception as e:
                        logger.error(f"Error placing tile {tile_id}: {e}")
                
                logger.info(f"Job {job_id}: Placed {tiles_placed}/{len(job['tiles'])} tiles")
                
                # Save reconstructed image
                output_path = f"output_{job['filename']}"
                cv2.imwrite(output_path, reconstructed)
                
                # Update job status
                processing_time = time.time() - job['start_time']
                job['status'] = 'completed'
                job['output_path'] = output_path
                
                # Update database
                conn = sqlite3.connect(DB_PATH)
                cursor = conn.cursor()
                cursor.execute('''
                    UPDATE jobs 
                    SET status = 'completed', completed_at = ?, processing_time = ?
                    WHERE job_id = ?
                ''', (datetime.now(), processing_time, job_id))
                conn.commit()
                conn.close()
                
                logger.info(f"Job {job_id}: Completed in {processing_time:.2f}s, saved to {output_path}")
                
                return output_path
        
        # Run reconstruction in separate thread to avoid blocking
        reconstruction_thread = threading.Thread(target=do_reconstruction, daemon=True)
        reconstruction_thread.start()
    
    def consume_results(self):
        """Background thread to consume results"""
        self.results_consumer.subscribe([RESULTS_TOPIC])
        logger.info("Results consumer started")
        
        while self.running:
            msg = self.results_consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Results consumer error: {msg.error()}")
                continue
            
            try:
                result = json.loads(msg.value().decode('utf-8'))
                job_id = result['job_id']
                tile_id = result['tile_id']
                
                with self.job_lock:
                    if job_id in self.active_jobs:
                        job = self.active_jobs[job_id]
                        
                        # Check if tile already processed (duplicate)
                        if tile_id in job['tiles']:
                            logger.warning(f"Job {job_id}: Duplicate tile {tile_id} received, ignoring")
                            continue
                        
                        job['tiles'][tile_id] = result['image_data']
                        job['received_tiles'] += 1
                        
                        # Store tile metadata
                        try:
                            conn = sqlite3.connect(DB_PATH)
                            cursor = conn.cursor()
                            cursor.execute('''
                                INSERT OR REPLACE INTO tiles (tile_id, job_id, row, col, worker_id, processing_time)
                                VALUES (?, ?, ?, ?, ?, ?)
                            ''', (tile_id, job_id, result['row'], result['col'], 
                                  result['worker_id'], result['processing_time']))
                            conn.commit()
                            conn.close()
                        except Exception as e:
                            logger.error(f"Error storing tile metadata: {e}")
                        
                        logger.info(f"Job {job_id}: Received tile {tile_id} ({job['received_tiles']}/{job['total_tiles']}) from {result['worker_id']}")
                        
                        # Check if job is complete
                        if job['received_tiles'] >= job['total_tiles']:
                            logger.info(f"Job {job_id}: All tiles received! Starting reconstruction")
                            # Trigger reconstruction
                            threading.Thread(target=lambda: self.reconstruct_image(job_id), daemon=True).start()
                    else:
                        logger.warning(f"Received result for unknown job: {job_id}")
            
            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode result message: {e}")
            except Exception as e:
                logger.error(f"Error processing result: {e}", exc_info=True)
    
    def consume_heartbeats(self):
        """Background thread to consume heartbeats"""
        self.heartbeat_consumer.subscribe([HEARTBEATS_TOPIC])
        logger.info("Heartbeat consumer started")
        
        while self.running:
            msg = self.heartbeat_consumer.poll(timeout=1.0)
            
            if msg is None:
                # Clean up stale workers (no heartbeat for 15 seconds)
                current_time = time.time()
                with self.worker_lock:
                    stale_workers = [
                        worker_id for worker_id, data in self.active_workers.items()
                        if current_time - data['last_seen'] > 15
                    ]
                    for worker_id in stale_workers:
                        logger.info(f"Worker {worker_id} marked as stale, removing")
                        del self.active_workers[worker_id]
                continue
            
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Heartbeat consumer error: {msg.error()}")
                continue
            
            try:
                heartbeat = json.loads(msg.value().decode('utf-8'))
                worker_id = heartbeat['worker_id']
                status = heartbeat.get('status', 'active')
                
                with self.worker_lock:
                    if status == 'active':
                        self.active_workers[worker_id] = {
                            'last_seen': time.time(),
                            'status': status,
                            'processed_count': heartbeat.get('processed_count', 0)
                        }
                        logger.debug(f"Heartbeat from {worker_id}: {heartbeat.get('processed_count', 0)} tasks")
                    elif status == 'inactive' and worker_id in self.active_workers:
                        logger.info(f"Worker {worker_id} shutting down")
                        del self.active_workers[worker_id]
            
            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode heartbeat message: {e}")
            except Exception as e:
                logger.error(f"Error processing heartbeat: {e}")
    
    def start_background_threads(self):
        """Start background consumer threads"""
        results_thread = threading.Thread(target=self.consume_results, daemon=True)
        results_thread.start()
        
        heartbeat_thread = threading.Thread(target=self.consume_heartbeats, daemon=True)
        heartbeat_thread.start()
        
        logger.info("Background threads started")
    
    def get_job_status(self, job_id):
        """Get status of a job"""
        with self.job_lock:
            if job_id in self.active_jobs:
                job = self.active_jobs[job_id]
                return {
                    'job_id': job_id,
                    'status': job['status'],
                    'progress': job['received_tiles'] / job['total_tiles'] * 100,
                    'received_tiles': job['received_tiles'],
                    'total_tiles': job['total_tiles'],
                    'output_path': job.get('output_path')
                }
        return None
    
    def get_active_workers(self):
        """Get list of active workers"""
        with self.worker_lock:
            return [{
                'worker_id': worker_id,
                'last_seen': data['last_seen'],
                'processed_count': data.get('processed_count', 0)
            } for worker_id, data in self.active_workers.items()]
    
    def shutdown(self):
        """Shutdown master node"""
        logger.info("Shutting down master node")
        self.running = False
        time.sleep(2)  # Give threads time to finish
        self.results_consumer.close()
        self.heartbeat_consumer.close()
        logger.info("Master node shutdown complete")

# Global master instance
master = None

def get_master():
    """Get or create master instance"""
    global master
    if master is None:
        master = MasterNode()
    return master