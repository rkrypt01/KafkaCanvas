from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import HTMLResponse, FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import sqlite3
import os
import shutil
from master import get_master


app = FastAPI(title="Distributed Image Processing Pipeline")

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize master node
master = get_master()

# Create uploads directory
os.makedirs("uploads", exist_ok=True)
os.makedirs("static", exist_ok=True)

@app.get("/", response_class=HTMLResponse)
async def index():
    """Serve the main page"""
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Distributed Image Processing Pipeline</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }

        body {
            font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
            background: #ffffff;
            color: #222;
            padding: 24px;
        }

        .container {
            max-width: 1100px;
            margin: 0 auto;
        }

        header {
            text-align: center;
            margin-bottom: 32px;
        }

        h1 {
            font-size: 2rem;
            font-weight: 600;
            margin-bottom: 6px;
        }

        .subtitle {
            font-size: 0.95rem;
            color: #777;
        }

        /* CARDS */
        .dashboard,
        .upload-section,
        .image-container,
        .progress-section {
            background: #fdf7ef;
            border-radius: 12px;
            padding: 24px;
            margin-bottom: 24px;
            border: 1px solid #f1e6d8;
        }

        /* WORKERS */
        .workers-status {
            display: flex;
            justify-content: space-between;
            align-items: center;
            gap: 16px;
        }

        .worker-count {
            font-size: 2.2rem;
            font-weight: 600;
            color: #e67e22;
        }

        .worker-badge {
            background: #fff1df;
            padding: 6px 12px;
            border-radius: 999px;
            font-size: 0.8rem;
        }

        /* UPLOAD */
        .upload-area {
            border: 1.5px dashed #e67e22;
            border-radius: 10px;
            padding: 32px;
            text-align: center;
            cursor: pointer;
        }

        .upload-area:hover {
            background: #fff4e6;
        }

        input[type="file"] {
            display: none;
        }

        .upload-icon {
            font-size: 2.5rem;
            margin-bottom: 10px;
        }

        /* BUTTON */
        .btn {
            background: #e67e22;
            color: white;
            border: none;
            border-radius: 8px;
            padding: 10px 18px;
            font-size: 0.95rem;
            cursor: pointer;
        }

        .btn:hover {
            background: #cf6d17;
        }

        .btn:disabled {
            opacity: 0.5;
            cursor: not-allowed;
        }

        /* RESULTS GRID */
        .results-section {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 24px;
        }

        .image-container img {
            width: 100%;
            border-radius: 8px;
        }

        .placeholder {
            background: #f3eee6;
            height: 320px;
            display: flex;
            align-items: center;
            justify-content: center;
            color: #999;
            border-radius: 8px;
            font-size: 0.9rem;
        }

        /* PROGRESS */
        .progress-bar-container {
            background: #eee;
            height: 10px;
            border-radius: 999px;
            overflow: hidden;
            margin-top: 16px;
        }

        .progress-bar {
            height: 100%;
            width: 0%;
            background: #e67e22;
            transition: width 0.3s ease;
        }

        .status-text {
            text-align: center;
            margin-top: 12px;
            font-size: 0.9rem;
            color: #666;
        }

        /* MODAL */
        .modal {
            display: none;
            position: fixed;
            inset: 0;
            background: rgba(0,0,0,0.4);
            align-items: center;
            justify-content: center;
        }

        .modal.active {
            display: flex;
        }

        .modal-content {
            background: white;
            padding: 24px;
            border-radius: 12px;
            max-width: 700px;
            width: 90%;
        }

        .close-btn {
            position: absolute;
            right: 18px;
            top: 12px;
            font-size: 1.5rem;
            cursor: pointer;
            color: #999;
        }

        /* TABLE */
        .metadata-table {
            width: 100%;
            border-collapse: collapse;
            margin-top: 16px;
            font-size: 0.9rem;
        }

        .metadata-table th,
        .metadata-table td {
            padding: 10px;
            border-bottom: 1px solid #eee;
            text-align: left;
        }

        .metadata-table th {
            background: #e67e22;
            color: white;
        }

        /* SPINNER */
        .spinner {
            border: 3px solid #eee;
            border-top: 3px solid #e67e22;
            border-radius: 50%;
            width: 28px;
            height: 28px;
            animation: spin 1s linear infinite;
            margin: 16px auto;
        }

        @keyframes spin {
            to { transform: rotate(360deg); }
        }
    </style>
</head>

<body>
    <div class="container">
        <header>
            <h1>Distributed Image Processing Pipeline</h1>
            <p class="subtitle">Powered by Apache Kafka & Computer Vision</p>
        </header>
        
        <div class="dashboard">
            <div class="workers-status">
                <div class="workers-info">
                    <h3>Active Workers</h3>
                    <div class="worker-count" id="workerCount">0</div>
                </div>
                <div class="worker-list" id="workerList"></div>
            </div>
            
            <div class="upload-section">
                <h2 style="margin-bottom: 20px; color: #333;"> Upload Image for Processing</h2>
                <div class="upload-area" id="uploadArea">
                    <div class="upload-icon">📁</div>
                    <p style="font-size: 1.2em; margin-bottom: 10px;">Drag & Drop your image here</p>
                    <p style="color: #666;">or click to browse (Min: 1024x1024 pixels)</p>
                    <input type="file" id="fileInput" accept="image/*">
                    <button class="btn" onclick="document.getElementById('fileInput').click()">
                        Choose File
                    </button>
                </div>
                <div id="fileName" style="margin-top: 15px; text-align: center; color: #555;"></div>
                <div style="text-align: center;">
                    <button class="btn" id="uploadBtn" onclick="uploadImage()" disabled>
                         Start Processing
                    </button>
                </div>
            </div>
        </div>
        
        <div class="progress-section" id="progressSection" style="display: none;">
            <h2 style="margin-bottom: 20px; color: #333;"> Processing Status</h2>
            <div class="status-text" id="statusText">Initializing...</div>
            <div class="progress-bar-container">
                <div class="progress-bar active" id="progressBar">0%</div>
            </div>
            <div style="text-align: center; color: #666;" id="tileInfo"></div>
            <div style="text-align: center;">
                <button class="btn metadata-btn" id="metadataBtn" onclick="showMetadata()" style="display: none;">
                     View Metadata
                </button>
            </div>
        </div>
        
        <div class="results-section">
            <div class="image-container">
                <h3> Original Image</h3>
                <div class="placeholder" id="originalPlaceholder">
                    No image uploaded yet
                </div>
                <img id="originalImage" style="display: none;">
            </div>
            
            <div class="image-container">
                <h3> Processed Image (Sepia Filter)</h3>
                <div class="placeholder" id="processedPlaceholder">
                    Waiting for processing...
                </div>
                <img id="processedImage" style="display: none;">
            </div>
        </div>
    </div>
    
    <div class="modal" id="metadataModal">
        <div class="modal-content">
            <span class="close-btn" onclick="closeMetadata()">&times;</span>
            <h2> Processing Metadata</h2>
            <div id="metadataContent">
                <div class="spinner"></div>
            </div>
        </div>
    </div>
    
    <script>
        let currentJobId = null;
        let selectedFile = null;
        
        // Update worker status every 3 seconds
        setInterval(updateWorkers, 3000);
        updateWorkers();
        
        // File upload handling
        const uploadArea = document.getElementById('uploadArea');
        const fileInput = document.getElementById('fileInput');
        const uploadBtn = document.getElementById('uploadBtn');
        
        uploadArea.addEventListener('dragover', (e) => {
            e.preventDefault();
            uploadArea.classList.add('dragover');
        });
        
        uploadArea.addEventListener('dragleave', () => {
            uploadArea.classList.remove('dragover');
        });
        
        uploadArea.addEventListener('drop', (e) => {
            e.preventDefault();
            uploadArea.classList.remove('dragover');
            const files = e.dataTransfer.files;
            if (files.length > 0) {
                handleFileSelect(files[0]);
            }
        });
        
        fileInput.addEventListener('change', (e) => {
            if (e.target.files.length > 0) {
                handleFileSelect(e.target.files[0]);
            }
        });
        
        function handleFileSelect(file) {
            if (!file.type.startsWith('image/')) {
                alert('Please select an image file');
                return;
            }
            
            selectedFile = file;
            document.getElementById('fileName').textContent = `Selected: ${file.name}`;
            uploadBtn.disabled = false;
            
            // Preview original image
            const reader = new FileReader();
            reader.onload = (e) => {
                const img = document.getElementById('originalImage');
                img.src = e.target.result;
                img.style.display = 'block';
                document.getElementById('originalPlaceholder').style.display = 'none';
            };
            reader.readAsDataURL(file);
        }
        
        async function updateWorkers() {
            try {
                const response = await fetch('/workers');
                const workers = await response.json();
                
                document.getElementById('workerCount').textContent = workers.length;
                
                const workerList = document.getElementById('workerList');
                workerList.innerHTML = workers.map(w => 
                    `<div class="worker-badge"> ${w}</div>`
                ).join('');
            } catch (error) {
                console.error('Error fetching workers:', error);
            }
        }
        
        async function uploadImage() {
            if (!selectedFile) {
                alert('Please select a file first');
                return;
            }
            
            const formData = new FormData();
            formData.append('file', selectedFile);
            
            uploadBtn.disabled = true;
            document.getElementById('progressSection').style.display = 'block';
            document.getElementById('statusText').textContent = 'Uploading image...';
            
            try {
                const response = await fetch('/upload', {
                    method: 'POST',
                    body: formData
                });
                
                if (!response.ok) {
                    const error = await response.json();
                    throw new Error(error.detail);
                }
                
                const result = await response.json();
                currentJobId = result.job_id;
                
                document.getElementById('statusText').textContent = 'Processing tiles...';
                
                // Start polling for progress
                pollProgress();
            } catch (error) {
                alert('Error uploading image: ' + error.message);
                uploadBtn.disabled = false;
                document.getElementById('progressSection').style.display = 'none';
            }
        }
        
        async function pollProgress() {
            if (!currentJobId) return;
            
            try {
                const response = await fetch(`/status/${currentJobId}`);
                const status = await response.json();
                
                if (!status) {
                    setTimeout(pollProgress, 1000);
                    return;
                }
                
                const progress = status.progress.toFixed(1);
                document.getElementById('progressBar').style.width = progress + '%';
                document.getElementById('progressBar').textContent = progress + '%';
                document.getElementById('tileInfo').textContent = 
                    `Tiles: ${status.received_tiles} / ${status.total_tiles}`;
                
                if (status.status === 'completed' && status.output_path) {
                    document.getElementById('statusText').textContent = ' Processing Complete!';
                    document.getElementById('progressBar').classList.remove('active');
                    
                    // Load processed image
                    const img = document.getElementById('processedImage');
                    img.src = `/output/${currentJobId}?t=${Date.now()}`;
                    img.style.display = 'block';
                    document.getElementById('processedPlaceholder').style.display = 'none';
                    
                    // Show metadata button
                    document.getElementById('metadataBtn').style.display = 'inline-block';
                    
                    // Re-enable upload
                    uploadBtn.disabled = false;
                } else {
                    setTimeout(pollProgress, 1000);
                }
            } catch (error) {
                console.error('Error polling progress:', error);
                setTimeout(pollProgress, 1000);
            }
        }
        
        async function showMetadata() {
            if (!currentJobId) return;
            
            document.getElementById('metadataModal').classList.add('active');
            document.getElementById('metadataContent').innerHTML = '<div class="spinner"></div>';
            
            try {
                const response = await fetch(`/metadata/${currentJobId}`);
                const data = await response.json();
                
                let html = '<h3>Job Information</h3>';
                html += '<table class="metadata-table"><tr><th>Property</th><th>Value</th></tr>';
                html += `<tr><td>Job ID</td><td>${data.job.job_id}</td></tr>`;
                html += `<tr><td>Filename</td><td>${data.job.original_filename}</td></tr>`;
                html += `<tr><td>Dimensions</td><td>${data.job.image_width} × ${data.job.image_height}</td></tr>`;
                html += `<tr><td>Tile Size</td><td>${data.job.tile_size} × ${data.job.tile_size}</td></tr>`;
                html += `<tr><td>Total Tiles</td><td>${data.job.total_tiles}</td></tr>`;
                html += `<tr><td>Processing Time</td><td>${data.job.processing_time.toFixed(2)}s</td></tr>`;
                html += `<tr><td>Created At</td><td>${data.job.created_at}</td></tr>`;
                html += '</table>';
                
                html += '<h3 style="margin-top: 30px;">Tile Processing Details</h3>';
                html += '<table class="metadata-table">';
                html += '<tr><th>Tile ID</th><th>Position</th><th>Worker</th><th>Time (s)</th></tr>';
                data.tiles.forEach(tile => {
                    html += `<tr>`;
                    html += `<td>${tile.tile_id}</td>`;
                    html += `<td>Row ${tile.row}, Col ${tile.col}</td>`;
                    html += `<td>${tile.worker_id}</td>`;
                    html += `<td>${tile.processing_time.toFixed(3)}</td>`;
                    html += `</tr>`;
                });
                html += '</table>';
                
                document.getElementById('metadataContent').innerHTML = html;
            } catch (error) {
                document.getElementById('metadataContent').innerHTML = 
                    '<p style="color: red;">Error loading metadata</p>';
            }
        }
        
        function closeMetadata() {
            document.getElementById('metadataModal').classList.remove('active');
        }
    </script>
</body>
</html>
    """

@app.post("/upload")
async def upload_image(file: UploadFile = File(...)):
    """Upload and process an image"""
    try:
        # Save uploaded file
        file_path = f"uploads/{file.filename}"
        with open(file_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        
        # Process image
        job_id = master.process_image(file_path, file.filename)
        
        if job_id is None:
            raise HTTPException(status_code=400, detail="Failed to process image")
        
        return {"job_id": job_id, "message": "Processing started"}
    
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")

@app.get("/status/{job_id}")
async def get_status(job_id: str):
    """Get job status"""
    status = master.get_job_status(job_id)
    return status

@app.get("/workers")
async def get_workers():
    """Get active workers"""
    workers = master.get_active_workers()
    return [w['worker_id'] for w in workers]

@app.get("/workers/detailed")
async def get_workers_detailed():
    """Get detailed worker information"""
    return master.get_active_workers()

@app.get("/output/{job_id}")
async def get_output(job_id: str):
    """Get processed image"""
    status = master.get_job_status(job_id)
    if status and status.get('output_path'):
        return FileResponse(status['output_path'])
    raise HTTPException(status_code=404, detail="Output not found")

@app.get("/metadata/{job_id}")
async def get_metadata(job_id: str):
    """Get job metadata from database"""
    try:
        conn = sqlite3.connect('image_processing.db')
        cursor = conn.cursor()
        
        # Get job info
        cursor.execute('SELECT * FROM jobs WHERE job_id = ?', (job_id,))
        job_row = cursor.fetchone()
        
        if not job_row:
            raise HTTPException(status_code=404, detail="Job not found")
        
        job_columns = [desc[0] for desc in cursor.description]
        job_data = dict(zip(job_columns, job_row))
        
        # Get tiles info
        cursor.execute('SELECT * FROM tiles WHERE job_id = ?', (job_id,))
        tiles_rows = cursor.fetchall()
        tiles_columns = [desc[0] for desc in cursor.description]
        tiles_data = [dict(zip(tiles_columns, row)) for row in tiles_rows]
        
        conn.close()
        
        return {
            "job": job_data,
            "tiles": tiles_data
        }
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)