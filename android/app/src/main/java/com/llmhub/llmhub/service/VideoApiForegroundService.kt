package com.llmhub.llmhub.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import com.llmhub.llmhub.MainActivity
import com.llmhub.llmhub.R
import com.llmhub.llmhub.videogen.LocalVideoApiServer

/**
 * Foreground service that keeps [LocalVideoApiServer] alive in the background so external apps
 * on the local Wi-Fi network (e.g., CyberGirl Hub) can call POST /api/video/generate reliably.
 */
class VideoApiForegroundService : Service() {

    companion object {
        private const val CHANNEL_ID = "llmhub_video_api_channel"
        private const val NOTIF_ID = 8825
        const val ACTION_START = "com.llmhub.llmhub.action.START_VIDEO_API"
        const val ACTION_STOP = "com.llmhub.llmhub.action.STOP_VIDEO_API"
        const val EXTRA_PORT = "port"

        fun start(context: Context, port: Int = LocalVideoApiServer.DEFAULT_PORT) {
            val intent = Intent(context, VideoApiForegroundService::class.java).apply {
                action = ACTION_START
                putExtra(EXTRA_PORT, port)
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            val intent = Intent(context, VideoApiForegroundService::class.java).apply {
                action = ACTION_STOP
            }
            context.startService(intent)
        }
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            LocalVideoApiServer.stop()
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
            return START_NOT_STICKY
        }

        val port = intent?.getIntExtra(EXTRA_PORT, LocalVideoApiServer.DEFAULT_PORT)
            ?: LocalVideoApiServer.DEFAULT_PORT
        createChannel()
        val notif = buildNotification(port)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(NOTIF_ID, notif)
        }

        LocalVideoApiServer.start(applicationContext, port)
        return START_STICKY
    }

    override fun onDestroy() {
        LocalVideoApiServer.stop()
        super.onDestroy()
    }

    private fun createChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(NotificationManager::class.java)
            if (nm.getNotificationChannel(CHANNEL_ID) == null) {
                val ch = NotificationChannel(
                    CHANNEL_ID,
                    "LAN Video API",
                    NotificationManager.IMPORTANCE_LOW
                ).apply {
                    description = "Keeps the local LTX-Video HTTP API running on Wi-Fi"
                }
                nm.createNotificationChannel(ch)
            }
        }
    }

    private fun buildNotification(port: Int): Notification {
        val openIntent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP
        }
        val pi = PendingIntent.getActivity(
            this,
            0,
            openIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val stopIntent = Intent(this, VideoApiForegroundService::class.java).apply {
            action = ACTION_STOP
        }
        val stopPi = PendingIntent.getService(
            this,
            1,
            stopIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val ip = LocalVideoApiServer.localLanIp()
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle("LLM Hub Video API")
            .setContentText("http://$ip:$port/api/video/generate")
            .setSmallIcon(R.mipmap.ic_launcher)
            .setOngoing(true)
            .setContentIntent(pi)
            .addAction(0, "Stop", stopPi)
            .build()
    }
}
