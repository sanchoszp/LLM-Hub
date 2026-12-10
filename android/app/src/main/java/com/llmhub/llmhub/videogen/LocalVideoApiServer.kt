package com.llmhub.llmhub.videogen

import android.content.Context
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.os.PowerManager
import android.util.Base64
import android.util.Log
import com.llmhub.llmhub.data.LLMModel
import com.llmhub.llmhub.data.ModelAvailabilityProvider
import com.llmhub.llmhub.data.ModelData
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.OutputStream
import java.net.Inet4Address
import java.net.InetAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.roundToInt

/**
 * Lightweight LAN HTTP API server exposing LLM Hub's on-device LTX-Video / SANA-Video engine
 * (Qualcomm Hexagon NPU / Adreno OpenCL / CPU) on port 8825.
 *
 * Endpoints:
 *   GET  /api/info            - server status, loaded model, downloaded video models
 *   GET  /api/video/models    - list downloaded video generation models + shapes/backends
 *   POST /api/video/generate  - generate MP4 from prompt (+ optional base64 init/end images)
 *   POST /api/video/unload    - unload currently loaded video model from NPU/RAM
 */
object LocalVideoApiServer {
    private const val TAG = "LocalVideoApiServer"
    const val DEFAULT_PORT = 8825
    private const val MAX_BODY_BYTES = 24 * 1024 * 1024 // 24 MB for base64 init/end images

    private val running = AtomicBoolean(false)
    private var serverSocket: ServerSocket? = null
    private var acceptThread: Thread? = null
    private val workerPool = Executors.newCachedThreadPool()
    private val genMutex = Mutex()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    @Volatile
    private var engine: VideoGenEngine? = null

    @Volatile
    private var appContext: Context? = null

    @Volatile
    private var currentStatus: String = "idle"

    private val _isRunning = MutableStateFlow(false)
    val isRunning: StateFlow<Boolean> = _isRunning.asStateFlow()

    private val _statusText = MutableStateFlow("stopped")
    val statusText: StateFlow<String> = _statusText.asStateFlow()

    var port: Int = DEFAULT_PORT
        private set

    fun start(context: Context, listenPort: Int = DEFAULT_PORT): Boolean {
        if (running.get()) return true
        val ctx = context.applicationContext
        appContext = ctx
        if (engine == null) {
            engine = VideoGenEngine(ctx)
        }
        return try {
            val sock = ServerSocket(listenPort, 8, InetAddress.getByName("0.0.0.0"))
            sock.reuseAddress = true
            serverSocket = sock
            port = listenPort
            running.set(true)
            _isRunning.value = true
            _statusText.value = "Listening on http://${localLanIp()}:$listenPort"

            acceptThread = Thread({
                Log.i(TAG, "LAN Video API listening on 0.0.0.0:$listenPort")
                while (running.get()) {
                    val client = try {
                        sock.accept()
                    } catch (_: Exception) {
                        if (!running.get()) break
                        continue
                    }
                    workerPool.execute { handleClient(client) }
                }
            }, "LocalVideoApiAccept").apply {
                isDaemon = true
                start()
            }
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to start LAN Video API on port $listenPort", e)
            stop()
            false
        }
    }

    fun stop() {
        running.set(false)
        _isRunning.value = false
        _statusText.value = "stopped"
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
        acceptThread = null
        try {
            engine?.cancel()
            engine?.unload()
        } catch (_: Exception) {
        }
        Log.i(TAG, "LAN Video API stopped")
    }

    fun localLanIp(): String {
        return try {
            val ifaces = NetworkInterface.getNetworkInterfaces()
            while (ifaces.hasMoreElements()) {
                val iface = ifaces.nextElement()
                if (!iface.isUp || iface.isLoopback) continue
                val addrs = iface.inetAddresses
                while (addrs.hasMoreElements()) {
                    val addr = addrs.nextElement()
                    if (addr is Inet4Address && !addr.isLoopbackAddress) {
                        val ip = addr.hostAddress
                        if (ip != null && (ip.startsWith("192.168.") || ip.startsWith("10.") || ip.startsWith("172."))) {
                            return ip
                        }
                    }
                }
            }
            "127.0.0.1"
        } catch (_: Exception) {
            "127.0.0.1"
        }
    }

    private fun handleClient(socket: Socket) {
        try {
            socket.soTimeout = 600_000 // 10 min for long video generation
            val input = BufferedInputStream(socket.getInputStream())
            val out = socket.getOutputStream()

            val firstLine = readLine(input) ?: return
            val parts = firstLine.split(' ')
            val method = parts.getOrElse(0) { "" }.uppercase()
            val path = parts.getOrElse(1) { "" }.substringBefore('?')

            val headers = mutableMapOf<String, String>()
            while (true) {
                val line = readLine(input) ?: break
                if (line.isEmpty()) break
                val colon = line.indexOf(':')
                if (colon > 0) {
                    headers[line.substring(0, colon).trim().lowercase()] =
                        line.substring(colon + 1).trim()
                }
            }

            if (method == "OPTIONS") {
                writeEmpty(out, "204 No Content")
                return
            }

            when {
                method == "GET" && (path == "/api/info" || path == "/health" || path == "/") -> {
                    handleInfo(out)
                }
                method == "GET" && path == "/api/video/models" -> {
                    handleModels(out)
                }
                method == "POST" && path == "/api/video/unload" -> {
                    runBlocking(Dispatchers.IO) {
                        genMutex.withLock {
                            engine?.cancel()
                            engine?.unload()
                            currentStatus = "idle"
                            _statusText.value = "Listening on http://${localLanIp()}:$port"
                        }
                    }
                    writeJson(out, "200 OK", JSONObject().put("ok", true))
                }
                method == "POST" && path == "/api/video/generate" -> {
                    val bodyBytes = readBody(input, headers, out) ?: return
                    handleGenerate(bodyBytes, out)
                }
                else -> {
                    writeJson(
                        out,
                        "404 Not Found",
                        JSONObject().put("error", "Unknown endpoint: $method $path")
                    )
                }
            }
        } catch (e: Exception) {
            Log.e(TAG, "Client handler error", e)
            try {
                writeJson(
                    socket.getOutputStream(),
                    "500 Internal Server Error",
                    JSONObject().put("error", e.message ?: e.toString())
                )
            } catch (_: Exception) {
            }
        } finally {
            try {
                socket.close()
            } catch (_: Exception) {
            }
        }
    }

    private fun handleInfo(out: OutputStream) {
        val models = downloadedVideoModels()
        val eng = engine
        val obj = JSONObject()
            .put("ok", true)
            .put("service", "llmhub-video-api")
            .put("port", port)
            .put("ip", localLanIp())
            .put("busy", genMutex.isLocked)
            .put("status", currentStatus)
            .put("loaded_model", eng?.loadedModel?.value?.name ?: JSONObject.NULL)
            .put("loaded_backend", eng?.loadedBackend?.value?.name ?: JSONObject.NULL)
            .put("downloaded_models", JSONArray(models.map { it.name }))
        writeJson(out, "200 OK", obj)
    }

    private fun handleModels(out: OutputStream) {
        val arr = JSONArray()
        for (m in downloadedVideoModels()) {
            val shape = VideoGenEngine.fixedShape(m)
            val obj = JSONObject()
                .put("name", m.name)
                .put("format", m.modelFormat)
                .put("backends", JSONArray(VideoGenEngine.supportedBackends(m).map { it.name }))
            if (shape != null) {
                obj.put("fixed_shape", JSONArray(listOf(shape.first, shape.second, shape.third)))
            }
            arr.put(obj)
        }
        writeJson(out, "200 OK", JSONObject().put("models", arr))
    }

    private fun handleGenerate(bodyBytes: ByteArray, out: OutputStream) {
        val reqJson = try {
            JSONObject(String(bodyBytes, Charsets.UTF_8))
        } catch (e: Exception) {
            writeJson(out, "400 Bad Request", JSONObject().put("error", "Invalid JSON: ${e.message}"))
            return
        }

        val prompt = reqJson.optString("prompt", "").trim()
        if (prompt.isEmpty()) {
            writeJson(out, "400 Bad Request", JSONObject().put("error", "Missing 'prompt'"))
            return
        }

        val negativePrompt = reqJson.optString("negative_prompt", "").trim()
        val requestedModelName = reqJson.optString("model", "").trim()
        val requestedBackendName = reqJson.optString("backend", "").trim().uppercase()
        val responseFormat = reqJson.optString("format", "mp4").trim().lowercase()

        val initBitmap = decodeBase64Bitmap(reqJson.optString("init_image_base64", ""))
        val endBitmap = decodeBase64Bitmap(reqJson.optString("end_image_base64", ""))
        val initStrength = reqJson.optDouble("init_strength", 1.0).toFloat().coerceIn(0f, 1f)
        val endStrength = reqJson.optDouble("end_strength", 1.0).toFloat().coerceIn(0f, 1f)

        val ctx = appContext
        val eng = engine
        if (ctx == null || eng == null) {
            writeJson(out, "503 Service Unavailable", JSONObject().put("error", "Engine not initialized"))
            return
        }

        val wakeLock = try {
            val pm = ctx.getSystemService(Context.POWER_SERVICE) as PowerManager
            pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "LLMHub::VideoApiWakeLock").apply {
                acquire(10 * 60 * 1000L)
            }
        } catch (_: Exception) {
            null
        }

        try {
            val outcome = runBlocking(Dispatchers.IO) {
                genMutex.withLock {
                    val models = downloadedVideoModels()
                    if (models.isEmpty()) {
                        return@withLock Result.failure<VideoGenResult>(
                            IllegalStateException("No video generation models downloaded in LLM Hub")
                        )
                    }

                    val targetModel = if (requestedModelName.isNotEmpty()) {
                        models.firstOrNull { it.name.equals(requestedModelName, ignoreCase = true) }
                            ?: models.firstOrNull { it.name.contains(requestedModelName, ignoreCase = true) }
                            ?: models.first()
                    } else {
                        eng.loadedModel.value?.takeIf { loaded -> models.any { it.name == loaded.name } }
                            ?: models.firstOrNull { it.modelFormat == VideoGenFormats.QNN }
                            ?: models.first()
                    }

                    val supported = VideoGenEngine.supportedBackends(targetModel)
                    val targetBackend = supported.firstOrNull { it.name == requestedBackendName }
                        ?: supported.first()

                    if (eng.loadedModel.value?.name != targetModel.name || eng.loadedBackend.value != targetBackend) {
                        currentStatus = "loading ${targetModel.name} ($targetBackend)"
                        _statusText.value = currentStatus
                        val loadRes = eng.load(targetModel, targetBackend) { p ->
                            if (p is VideoGenProgress.LoadingModel) {
                                currentStatus = "loading ${(p.fraction * 100).roundToInt()}%"
                            }
                        }
                        if (loadRes.isFailure) {
                            currentStatus = "idle"
                            _statusText.value = "Listening on http://${localLanIp()}:$port"
                            return@withLock Result.failure<VideoGenResult>(
                                loadRes.exceptionOrNull() ?: IllegalStateException("Failed to load model")
                            )
                        }
                    }

                    val fixed = VideoGenEngine.fixedShape(targetModel)
                    val width = fixed?.first ?: snapDim(reqJson.optInt("width", 512))
                    val height = fixed?.second ?: snapDim(reqJson.optInt("height", 320))
                    val frames = fixed?.third ?: snapFrames(reqJson.optInt("frames", 25))
                    val fps = reqJson.optInt("fps", 24).coerceIn(8, 30)
                    val steps = reqJson.optInt("steps", 8).coerceIn(4, 20)
                    val seed = reqJson.optLong("seed", -1L)

                    val request = VideoGenRequest(
                        prompt = prompt,
                        negativePrompt = negativePrompt,
                        width = width,
                        height = height,
                        numFrames = frames,
                        fps = fps,
                        steps = steps,
                        seed = seed,
                        initImage = initBitmap,
                        initStrength = initStrength,
                        endImage = endBitmap,
                        endStrength = endStrength
                    )

                    currentStatus = "generating (${targetModel.name})"
                    _statusText.value = currentStatus
                    val genRes = eng.generate(request) { p ->
                        currentStatus = when (p) {
                            is VideoGenProgress.LoadingModel -> "loading ${(p.fraction * 100).roundToInt()}%"
                            VideoGenProgress.EncodingPrompt -> "encoding prompt"
                            is VideoGenProgress.Denoising -> "denoising ${p.step}/${p.totalSteps}"
                            VideoGenProgress.DecodingFrames -> "decoding frames"
                            VideoGenProgress.WritingVideo -> "writing mp4"
                        }
                        _statusText.value = currentStatus
                    }
                    currentStatus = "idle"
                    _statusText.value = "Listening on http://${localLanIp()}:$port"
                    genRes
                }
            }

            outcome.onSuccess { res ->
                val mp4Bytes = res.videoFile.readBytes()
                if (responseFormat == "json") {
                    val b64 = Base64.encodeToString(mp4Bytes, Base64.NO_WRAP)
                    val resp = JSONObject()
                        .put("ok", true)
                        .put("frames", res.frameCount)
                        .put("fps", res.fps)
                        .put("elapsed_ms", res.elapsedMs)
                        .put("video_base64", b64)
                    writeJson(out, "200 OK", resp)
                } else {
                    val hdr = buildString {
                        append("HTTP/1.1 200 OK\r\n")
                        append("Content-Type: video/mp4\r\n")
                        append("Content-Length: ${mp4Bytes.size}\r\n")
                        append("X-Elapsed-Ms: ${res.elapsedMs}\r\n")
                        append("X-Frames: ${res.frameCount}\r\n")
                        append("X-Fps: ${res.fps}\r\n")
                        append("Access-Control-Allow-Origin: *\r\n")
                        append("Connection: close\r\n\r\n")
                    }
                    out.write(hdr.toByteArray())
                    out.write(mp4Bytes)
                    out.flush()
                }
            }.onFailure { err ->
                Log.e(TAG, "Video generation failed", err)
                writeJson(
                    out,
                    "500 Internal Server Error",
                    JSONObject().put("ok", false).put("error", err.message ?: err.toString())
                )
            }
        } finally {
            try {
                if (wakeLock?.isHeld == true) wakeLock.release()
            } catch (_: Exception) {
            }
        }
    }

    private fun downloadedVideoModels(): List<LLMModel> {
        val ctx = appContext ?: return emptyList()
        val names = runBlocking(Dispatchers.IO) {
            ModelAvailabilityProvider.downloadedNames(ctx)
        }
        return ModelData.videoGenerationModels.filter { it.name in names }
    }

    private fun decodeBase64Bitmap(raw: String): Bitmap? {
        if (raw.isBlank()) return null
        return try {
            val clean = if (raw.contains(",")) raw.substringAfter(",") else raw
            val bytes = Base64.decode(clean, Base64.DEFAULT)
            val opts = BitmapFactory.Options().apply {
                inPreferredConfig = Bitmap.Config.ARGB_8888
            }
            BitmapFactory.decodeByteArray(bytes, 0, bytes.size, opts)
        } catch (e: Exception) {
            Log.w(TAG, "Failed to decode base64 image: ${e.message}")
            null
        }
    }

    private fun snapDim(v: Int): Int = ((v / 32f).roundToInt() * 32).coerceIn(320, 768)

    private fun snapFrames(v: Int): Int {
        val n = ((v - 1) / 8f).roundToInt().coerceIn(1, 15)
        return n * 8 + 1
    }

    private fun readLine(input: BufferedInputStream): String? {
        val buf = ByteArrayOutputStream()
        while (true) {
            val c = input.read()
            if (c < 0) return if (buf.size() == 0) null else buf.toString("UTF-8")
            if (c == 10) break
            if (c != 13) buf.write(c)
            if (buf.size() > 16384) throw IllegalArgumentException("Header line too long")
        }
        return buf.toString("UTF-8")
    }

    private fun readBody(
        input: BufferedInputStream,
        headers: Map<String, String>,
        out: OutputStream
    ): ByteArray? {
        if (headers["expect"]?.lowercase() == "100-continue") {
            out.write("HTTP/1.1 100 Continue\r\n\r\n".toByteArray())
            out.flush()
        }
        val len = headers["content-length"]?.toIntOrNull()
        if (len == null || len !in 1..MAX_BODY_BYTES) {
            writeJson(out, "413 Payload Too Large", JSONObject().put("error", "Invalid or oversized Content-Length"))
            return null
        }
        val body = ByteArray(len)
        var read = 0
        while (read < len) {
            val n = input.read(body, read, len - read)
            if (n <= 0) break
            read += n
        }
        return body
    }

    private fun writeJson(out: OutputStream, status: String, json: JSONObject) {
        val bytes = json.toString().toByteArray(Charsets.UTF_8)
        val hdr = "HTTP/1.1 $status\r\n" +
            "Content-Type: application/json\r\n" +
            "Content-Length: ${bytes.size}\r\n" +
            "Access-Control-Allow-Origin: *\r\n" +
            "Connection: close\r\n\r\n"
        out.write(hdr.toByteArray())
        out.write(bytes)
        out.flush()
    }

    private fun writeEmpty(out: OutputStream, status: String) {
        val hdr = "HTTP/1.1 $status\r\n" +
            "Access-Control-Allow-Origin: *\r\n" +
            "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n" +
            "Access-Control-Allow-Headers: Content-Type, Authorization\r\n" +
            "Connection: close\r\n\r\n"
        out.write(hdr.toByteArray())
        out.flush()
    }
}
