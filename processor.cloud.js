const axios = require('axios');
const FormData = require('form-data');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { S3Client, PutObjectCommand } = require('@aws-sdk/client-s3');
require('dotenv').config({ path: process.env.ENV_FILE || '.env.cloud' });

// Configuration
const RUNPOD_API_KEY = process.env.RUNPOD_API_KEY;
const RUNPOD_ENDPOINT_ID = process.env.RUNPOD_ENDPOINT_ID;
const RUNPOD_BASE_URL = `https://api.runpod.ai/v2/${RUNPOD_ENDPOINT_ID}`;

// Auto-detect API URL
const API_BASE_URL = process.env.API_BASE_URL || 
                     (process.env.NODE_ENV === 'production' 
                       ? 'https://stickers-app-2phz.onrender.com/api' 
                       : 'http://localhost:3000/api');

const PROCESSOR_SECRET = process.env.PROCESSOR_SECRET;
const POLL_INTERVAL = parseInt(process.env.POLL_INTERVAL) || 10000; // 10 seconds
const RUNPOD_POLL_INTERVAL = parseInt(process.env.RUNPOD_POLL_INTERVAL) || 2000; // 2 seconds (fast polling for ~6s jobs)
const RUNPOD_TIMEOUT = parseInt(process.env.RUNPOD_TIMEOUT) || 300000; // 5 minutes
const MAX_CONCURRENT = parseInt(process.env.MAX_CONCURRENT) || 5; // Max parallel RunPod jobs (match worker count)

// S3: upload results directly so we skip the base64 hop through the backend.
// Falls back to sending base64 to the backend if these aren't configured.
const AWS_REGION = process.env.AWS_REGION || 'us-east-1';
const S3_BUCKET_NAME = process.env.S3_BUCKET_NAME;
const s3DirectUploadEnabled = Boolean(
    S3_BUCKET_NAME && process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY
);
const s3Client = s3DirectUploadEnabled
    ? new S3Client({
        region: AWS_REGION,
        credentials: {
            accessKeyId: process.env.AWS_ACCESS_KEY_ID,
            secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY
        }
    })
    : null;

// Authentication token
let authToken = null;

// Track active jobs for parallel processing
const activeJobs = new Set(); // Set of submission IDs currently being processed

// Load workflow template
let WORKFLOW_TEMPLATE;
try {
    WORKFLOW_TEMPLATE = JSON.parse(fs.readFileSync(path.join(__dirname, 'workflow.json'), 'utf-8'));
    console.log('✅ Loaded workflow template');
} catch (error) {
    console.error('❌ Failed to load workflow.json:', error.message);
    process.exit(1);
}

// Generate UUID
function generateUUID() {
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
        const r = Math.random() * 16 | 0;
        const v = c === 'x' ? r : (r & 0x3 | 0x8);
        return v.toString(16);
    });
}

// Test RunPod connection
async function testRunPodConnection() {
    try {
        const response = await axios.get(`${RUNPOD_BASE_URL}/health`, {
            headers: { 'Authorization': `Bearer ${RUNPOD_API_KEY}` },
            timeout: 10000
        });
        console.log(`✅ Connected to RunPod endpoint: ${RUNPOD_ENDPOINT_ID}`);
        console.log(`   Workers: ready=${response.data.workers?.ready || 0}, running=${response.data.workers?.running || 0}`);
        return true;
    } catch (error) {
        console.error(`❌ Cannot reach RunPod endpoint:`, error.message);
        return false;
    }
}

// Authenticate processor with backend
async function authenticateProcessor() {
    try {
        authToken = PROCESSOR_SECRET;
        
        const response = await axios.get(`${API_BASE_URL}/submissions/stuck`, {
            headers: { 'Authorization': `Bearer ${authToken}` }
        });
        
        console.log('✅ Authenticated with backend server');
        return true;
    } catch (error) {
        console.error('❌ Failed to authenticate with backend:', error.message);
        return false;
    }
}

// Upload a generated result image directly to S3, returning its public URL.
// Results are PNGs (transparent background from RMBG), so store them as PNG.
async function uploadResultToS3(base64Data) {
    const base64 = base64Data.replace(/^data:image\/\w+;base64,/, '');
    const buffer = Buffer.from(base64, 'base64');
    const key = `results/${Date.now()}-${crypto.randomBytes(8).toString('hex')}.png`;
    await s3Client.send(new PutObjectCommand({
        Bucket: S3_BUCKET_NAME,
        Key: key,
        Body: buffer,
        ContentType: 'image/png',
        CacheControl: 'max-age=31536000'
    }));
    return `https://${S3_BUCKET_NAME}.s3.${AWS_REGION}.amazonaws.com/${key}`;
}

// Download image from URL and convert to base64
async function downloadImageFromUrl(url) {
    try {
        console.log(`  📥 Downloading image from S3: ${url}`);
        const response = await axios.get(url, { responseType: 'arraybuffer' });
        const base64 = Buffer.from(response.data).toString('base64');
        return base64; // Return raw base64, no data URL prefix
    } catch (error) {
        throw new Error(`Failed to download image from URL: ${error.message}`);
    }
}

// Submit workflow to RunPod Serverless
async function submitToRunPod(workflow, inputImageBase64) {
    try {
        const payload = {
            input: {
                workflow: workflow,
                images: [
                    {
                        name: 'upload.png',
                        image: inputImageBase64 // base64 encoded image
                    }
                ]
            }
        };

        console.log('  🚀 Submitting job to RunPod...');
        const response = await axios.post(`${RUNPOD_BASE_URL}/run`, payload, {
            headers: {
                'Authorization': `Bearer ${RUNPOD_API_KEY}`,
                'Content-Type': 'application/json'
            },
            maxBodyLength: Infinity,
            maxContentLength: Infinity
        });

        const jobId = response.data.id;
        console.log(`  📋 RunPod Job ID: ${jobId} (status: ${response.data.status})`);
        return jobId;
    } catch (error) {
        if (error.response) {
            throw new Error(`RunPod submit error (${error.response.status}): ${JSON.stringify(error.response.data)}`);
        }
        throw new Error(`RunPod submit error: ${error.message}`);
    }
}

// Poll RunPod for job completion
async function waitForRunPodResult(jobId) {
    const startTime = Date.now();

    while (Date.now() - startTime < RUNPOD_TIMEOUT) {
        try {
            const response = await axios.get(`${RUNPOD_BASE_URL}/status/${jobId}`, {
                headers: { 'Authorization': `Bearer ${RUNPOD_API_KEY}` }
            });

            const { status, output, error: jobError } = response.data;

            if (status === 'COMPLETED') {
                console.log('  ✅ RunPod job completed');
                return output;
            }

            if (status === 'FAILED') {
                console.error('  ❌ RunPod FULL error response:', JSON.stringify(response.data, null, 2));
                const details = output?.details ? `\nDetails: ${JSON.stringify(output.details)}` : '';
                throw new Error(`RunPod job failed: ${jobError || 'Unknown error'}${details}`);
            }

            if (status === 'CANCELLED') {
                throw new Error('RunPod job was cancelled');
            }

            // Still running (IN_QUEUE or IN_PROGRESS)
            const elapsed = Math.round((Date.now() - startTime) / 1000);
            console.log(`  ⏳ [${jobId.substring(0, 8)}] RunPod status: ${status} (${elapsed}s elapsed)`);

            await new Promise(resolve => setTimeout(resolve, RUNPOD_POLL_INTERVAL));
        } catch (error) {
            if (error.message.includes('RunPod job failed') || error.message.includes('cancelled')) {
                throw error;
            }
            console.error(`  ⚠️  Error polling RunPod status: ${error.message}`);
            await new Promise(resolve => setTimeout(resolve, RUNPOD_POLL_INTERVAL));
        }
    }

    // Timeout - try to cancel the job
    try {
        await axios.post(`${RUNPOD_BASE_URL}/cancel/${jobId}`, {}, {
            headers: { 'Authorization': `Bearer ${RUNPOD_API_KEY}` }
        });
    } catch (e) { /* ignore cancel errors */ }

    throw new Error(`RunPod job timed out after ${RUNPOD_TIMEOUT / 1000}s`);
}

// Add log entry to submission
async function addLog(submissionId, message, level = 'info') {
    try {
        await axios.post(
            `${API_BASE_URL}/submissions/${submissionId}/logs`,
            { message, level },
            {
                headers: {
                    'Authorization': `Bearer ${authToken}`,
                    'Content-Type': 'application/json'
                }
            }
        );
        
        const emoji = level === 'error' ? '❌' : level === 'warning' ? '⚠️' : '📝';
        console.log(`  ${emoji} ${message}`);
    } catch (error) {
        console.error(`  ⚠️  Failed to log: ${error.message}`);
    }
}

// Process submission via RunPod
async function processSubmission(submission) {
    console.log(`\n🎨 Processing submission: ${submission.name} (${submission._id})`);
    
    try {
        // Check retry count
        if (submission.retryCount >= 3) {
            console.log(`  ⚠️  Max retries reached, marking as failed`);
            await axios.patch(
                `${API_BASE_URL}/submissions/${submission._id}/fail`,
                { reason: 'Maximum retry attempts (3) exceeded' },
                {
                    headers: {
                        'Authorization': `Bearer ${authToken}`,
                        'Content-Type': 'application/json'
                    }
                }
            );
            return;
        }
        
        // Update status to processing
        console.log(`  📝 Updating status to processing...`);
        await axios.patch(
            `${API_BASE_URL}/submissions/${submission._id}/status`,
            { status: 'processing' },
            {
                headers: {
                    'Authorization': `Bearer ${authToken}`,
                    'Content-Type': 'application/json'
                }
            }
        );

        // Update processingStartedAt
        await axios.patch(
            `${API_BASE_URL}/submissions/${submission._id}`,
            { processingStartedAt: new Date() },
            {
                headers: {
                    'Authorization': `Bearer ${authToken}`,
                    'Content-Type': 'application/json'
                }
            }
        );
        
        await addLog(submission._id, `Starting generation for ${submission.name}`, 'info');
        
        // Handle photo (S3 URL or legacy base64)
        let imageBase64;
        if (submission.photo.startsWith('http://') || submission.photo.startsWith('https://')) {
            await addLog(submission._id, 'Downloading photo from S3', 'info');
            imageBase64 = await downloadImageFromUrl(submission.photo);
        } else {
            // Legacy base64 - strip data URL prefix
            imageBase64 = submission.photo.replace(/^data:image\/\w+;base64,/, '');
        }
        
        // Prepare workflow (deep clone)
        const workflow = JSON.parse(JSON.stringify(WORKFLOW_TEMPLATE));
        
        // Update workflow nodes
        workflow["540"]["inputs"]["text"] = submission.prompt;           // Sticker Prompt
        workflow["564"]["inputs"]["text"] = submission.customText || ''; // Text On Image
        workflow["326"]["inputs"]["image"] = "upload.png";              // Load Image (will be uploaded by RunPod worker)
        workflow["404"]["inputs"]["seed"] = Math.floor(Math.random() * 1000000000); // Random seed
        
        // Submit to RunPod
        await addLog(submission._id, 'Submitting to RunPod GPU...', 'info');
        const jobId = await submitToRunPod(workflow, imageBase64);
        
        await addLog(submission._id, `RunPod job ${jobId} started, generating stickers...`, 'info');
        
        // Wait for completion
        const output = await waitForRunPodResult(jobId);
        
        // Process output images from RunPod
        // The runpod-worker-comfy returns images as base64 in output.images
        let images = [];
        
        // Debug: log the output structure
        console.log(`  📦 RunPod output keys: ${output ? Object.keys(output).join(', ') : 'null'}`);
        if (output && output.images) {
            console.log(`  📦 Images count: ${output.images.length}, first image type: ${typeof output.images[0]}`);
            if (output.images[0] && typeof output.images[0] === 'object') {
                console.log(`  📦 First image keys: ${Object.keys(output.images[0]).join(', ')}`);
            }
        }
        
        if (output && output.images && output.images.length > 0) {
            // Standard runpod-worker-comfy output format
            images = output.images.map((img, idx) => {
                if (typeof img === 'string') {
                    // Pure base64 string
                    return {
                        data: `data:image/png;base64,${img}`,
                        filename: `sticker_${idx + 1}.png`
                    };
                } else if (img && (img.image || img.data)) {
                    // Object with image or data property
                    const imgData = img.image || img.data;
                    return {
                        data: imgData.startsWith('data:') ? imgData : `data:image/png;base64,${imgData}`,
                        filename: img.filename || `sticker_${idx + 1}.png`
                    };
                } else {
                    // Unknown format - log and skip
                    console.warn(`  ⚠️  Unknown image format at index ${idx}:`, JSON.stringify(img).substring(0, 200));
                    return null;
                }
            }).filter(img => img !== null);
        } else if (output && output.message) {
            // Some worker versions return a different format
            throw new Error(`RunPod worker message: ${output.message}`);
        } else {
            console.error(`  ❌ Full RunPod output:`, JSON.stringify(output).substring(0, 500));
            throw new Error('No images in RunPod output');
        }
        
        // Validate image count
        if (images.length !== 4) {
            console.warn(`  ⚠️  Expected 4 images, got ${images.length}`);
            // Don't fail - some might still be usable
            if (images.length === 0) {
                throw new Error(`Expected 4 images, got 0`);
            }
        }
        
        await addLog(submission._id, `Received ${images.length} images, uploading to S3...`, 'info');

        // Upload results directly to S3 (in parallel) and send only URLs to the
        // backend. This skips shipping several MB of base64 through an extra hop
        // and re-uploading on the backend. Falls back to base64 if S3 isn't set.
        let payloadImages = images;
        if (s3DirectUploadEnabled) {
            try {
                payloadImages = await Promise.all(images.map(async (img) => ({
                    url: await uploadResultToS3(img.data),
                    filename: img.filename,
                    createdAt: img.createdAt || new Date()
                })));
                console.log(`  ☁️  Uploaded ${payloadImages.length} images directly to S3`);
            } catch (s3Error) {
                console.error(`  ⚠️  Direct S3 upload failed, falling back to base64: ${s3Error.message}`);
                payloadImages = images;
            }
        }

        // Update submission with generated images (with retry logic)
        console.log(`  📤 Updating submission ${submission._id} with ${payloadImages.length} images...`);
        
        let updateSuccess = false;
        const retryAttempts = 3;
        
        for (let attempt = 1; attempt <= retryAttempts; attempt++) {
            try {
                const updateResponse = await axios.patch(
                    `${API_BASE_URL}/submissions/${submission._id}/images`,
                    {
                        processorSecret: PROCESSOR_SECRET,
                        generatedImages: payloadImages
                    },
                    {
                        headers: { 'Content-Type': 'application/json' },
                        timeout: 180000 // 3 minute timeout (S3 fallback path)
                    }
                );
                
                if (updateResponse.data.status === 'completed' && 
                    updateResponse.data.generatedImages?.length > 0) {
                    updateSuccess = true;
                    console.log(`  ✅ Verified: ${updateResponse.data.generatedImages.length} images saved`);
                    break;
                } else {
                    console.warn(`  ⚠️  Update response missing data, will retry...`);
                }
            } catch (updateError) {
                console.error(`  ❌ Update attempt ${attempt}/${retryAttempts} failed: ${updateError.message}`);
                if (attempt < retryAttempts) {
                    await new Promise(resolve => setTimeout(resolve, 5000));
                } else {
                    throw new Error(`Failed to update submission after ${retryAttempts} attempts: ${updateError.message}`);
                }
            }
        }
        
        if (!updateSuccess) {
            throw new Error('Update appeared to succeed but verification failed');
        }
        
        await addLog(submission._id, 'Generation complete! Stickers ready.', 'info');
        console.log('  ✅ Submission completed successfully');
        
    } catch (error) {
        console.error(`  ❌ Processing failed: ${error.message}`);
        
        const newRetryCount = (submission.retryCount || 0) + 1;
        
        try {
            if (newRetryCount < 3) {
                await axios.patch(
                    `${API_BASE_URL}/submissions/${submission._id}`,
                    { status: 'approved', retryCount: newRetryCount },
                    {
                        headers: {
                            'Authorization': `Bearer ${authToken}`,
                            'Content-Type': 'application/json'
                        }
                    }
                );
                await addLog(submission._id, `Failed: ${error.message}. Retry #${newRetryCount}/3`, 'warning');
                console.log(`  🔄 Retry ${newRetryCount}/3 - moved back to queue`);
            } else {
                await axios.patch(
                    `${API_BASE_URL}/submissions/${submission._id}/fail`,
                    { reason: error.message },
                    {
                        headers: {
                            'Authorization': `Bearer ${authToken}`,
                            'Content-Type': 'application/json'
                        }
                    }
                );
                console.log(`  ❌ Max retries (3) reached - marked as failed`);
            }
        } catch (updateError) {
            console.error(`  ❌ Failed to update submission: ${updateError.message}`);
        }
    }
}

// Poll for approved submissions (parallel processing)
async function pollForSubmissions() {
    // How many slots are available?
    const availableSlots = MAX_CONCURRENT - activeJobs.size;
    if (availableSlots <= 0) return;
    
    try {
        const response = await axios.get(
            `${API_BASE_URL}/submissions/approved/queue?processorSecret=${PROCESSOR_SECRET}`
        );
        
        const submissions = response.data;
        if (!submissions || submissions.length === 0) return;
        
        // Filter out submissions we're already processing
        const newSubmissions = submissions.filter(s => !activeJobs.has(s._id));
        if (newSubmissions.length === 0) return;
        
        // Take up to availableSlots submissions
        const batch = newSubmissions.slice(0, availableSlots);
        
        console.log(`\n📬 Found ${submissions.length} submission(s), picking up ${batch.length} (${activeJobs.size} active, ${MAX_CONCURRENT} max)`);
        
        // Fire all jobs in parallel (don't await — let them run concurrently)
        for (const submission of batch) {
            activeJobs.add(submission._id);
            
            // Process in background — don't block the poll loop
            processSubmission(submission)
                .then(() => {
                    console.log(`✅ [${submission.name}] Complete`);
                })
                .catch((error) => {
                    console.error(`❌ [${submission.name}] Unhandled error: ${error.message}`);
                })
                .finally(() => {
                    activeJobs.delete(submission._id);
                });
        }
    } catch (error) {
        console.error('❌ Poll error:', error.message);
    }
}

// Reset stuck submissions
async function resetStuckSubmissions() {
    try {
        const response = await axios.get(`${API_BASE_URL}/submissions/stuck`, {
            headers: { 'Authorization': `Bearer ${authToken}` }
        });
        
        if (response.data.reset > 0) {
            console.log(`🔄 Reset ${response.data.reset} stuck submission(s)`);
        }
    } catch (error) {
        console.error('⚠️  Warning: Could not check for stuck submissions:', error.message);
    }
}

// Fetch RunPod worker readiness for the admin UI (warm vs cold-start messaging)
async function fetchRunPodHealth() {
    try {
        const response = await axios.get(`${RUNPOD_BASE_URL}/health`, {
            headers: { 'Authorization': `Bearer ${RUNPOD_API_KEY}` },
            timeout: 8000
        });
        const workers = response.data?.workers || {};
        return {
            workers: {
                ready: workers.ready || 0,
                running: workers.running || 0,
                initializing: workers.initializing || workers.starting || 0,
                idle: workers.idle || 0,
                throttled: workers.throttled || 0
            },
            jobs: response.data?.jobs || undefined,
            checkedAt: new Date().toISOString()
        };
    } catch (error) {
        return {
            error: error.message,
            checkedAt: new Date().toISOString()
        };
    }
}

// Send heartbeat (includes RunPod worker counts when available)
async function sendHeartbeat() {
    try {
        const runpod = await fetchRunPodHealth();
        await axios.post(`${API_BASE_URL}/processor/heartbeat`, { runpod }, {
            headers: { 'Authorization': `Bearer ${authToken}` }
        });
        if (runpod.error) {
            console.log(`💓 Heartbeat sent (RunPod health unavailable: ${runpod.error})`);
        } else {
            const w = runpod.workers || {};
            console.log(`💓 Heartbeat sent (RunPod ready=${w.ready || 0} running=${w.running || 0} init=${w.initializing || 0})`);
        }
    } catch (error) {
        console.error('❌ Failed to send heartbeat:', error.message);
    }
}

// Main function
async function main() {
    console.log('🚀 ComfyUI Cloud Processor Starting...\n');
    console.log('☁️  Mode: RunPod Serverless\n');
    
    // Validate configuration
    if (!PROCESSOR_SECRET) {
        console.error('❌ PROCESSOR_SECRET not set');
        process.exit(1);
    }
    if (!RUNPOD_API_KEY) {
        console.error('❌ RUNPOD_API_KEY not set');
        process.exit(1);
    }
    if (!RUNPOD_ENDPOINT_ID) {
        console.error('❌ RUNPOD_ENDPOINT_ID not set');
        process.exit(1);
    }
    
    console.log('✅ Configuration loaded:');
    console.log(`   RunPod Endpoint: ${RUNPOD_ENDPOINT_ID}`);
    console.log(`   API: ${API_BASE_URL}`);
    console.log(`   RunPod Timeout: ${RUNPOD_TIMEOUT / 1000}s`);
    console.log(`   RunPod Poll Interval: ${RUNPOD_POLL_INTERVAL}ms`);
    console.log(`   Max Concurrent Jobs: ${MAX_CONCURRENT}`);
    console.log(`   Processor Secret: ${PROCESSOR_SECRET.substring(0, 4)}****`);
    
    // Test RunPod connection
    const runpodConnected = await testRunPodConnection();
    if (!runpodConnected) {
        console.error('❌ Cannot connect to RunPod. Check your API key and endpoint ID.');
        process.exit(1);
    }
    
    // Authenticate with backend
    const authenticated = await authenticateProcessor();
    if (!authenticated) {
        console.error('❌ Cannot authenticate with backend.');
        process.exit(1);
    }
    
    // Reset stuck submissions
    console.log('🔍 Checking for stuck submissions...');
    await resetStuckSubmissions();
    
    console.log(`\n📡 Polling API at: ${API_BASE_URL}`);
    console.log(`⏱️  Poll interval: ${POLL_INTERVAL}ms\n`);
    console.log('👀 Watching for approved submissions...\n');
    
    // Start polling
    setInterval(pollForSubmissions, POLL_INTERVAL);
    setInterval(sendHeartbeat, 30000);
    
    // Initial poll + heartbeat
    pollForSubmissions();
    sendHeartbeat();
}

// Graceful shutdown
process.on('SIGINT', () => {
    console.log('\n\n👋 Shutting down cloud processor...');
    process.exit(0);
});

main();
