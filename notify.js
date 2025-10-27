import admin from 'firebase-admin';
import fs from 'fs';
import path from 'path';

let initialized = false;

function tryLoadServiceAccount() {
  // 1) Inline JSON via FIREBASE_SERVICE_ACCOUNT_JSON
  const inline = process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
  if (inline) {
    // If it's raw JSON starting with '{', parse directly; otherwise treat as a file path
    const looksJson = inline.trim().startsWith('{');
    if (looksJson) {
      try {
        return JSON.parse(inline);
      } catch (e) {
        console.error('[notify] Invalid FIREBASE_SERVICE_ACCOUNT_JSON content:', e.message || e);
      }
    } else {
      // It might be a path (optionally prefixed with file:)
      const p = inline.startsWith('file:') ? inline.slice(5) : inline;
      try {
        const filePath = path.isAbsolute(p) ? p : path.resolve(process.cwd(), p);
        const raw = fs.readFileSync(filePath, 'utf8');
        return JSON.parse(raw);
      } catch (e) {
        console.error('[notify] Failed to read FIREBASE_SERVICE_ACCOUNT_JSON as file path:', e.message || e);
      }
    }
  }

  // 2) Explicit file path env vars
  const fileEnv = process.env.FIREBASE_SERVICE_ACCOUNT_FILE || process.env.GOOGLE_APPLICATION_CREDENTIALS;
  if (fileEnv) {
    try {
      const filePath = path.isAbsolute(fileEnv) ? fileEnv : path.resolve(process.cwd(), fileEnv);
      const raw = fs.readFileSync(filePath, 'utf8');
      return JSON.parse(raw);
    } catch (e) {
      console.error('[notify] Failed to read service account file from env path:', e.message || e);
    }
  }

  // 3) Fallback to local firebase-admin.json in project root
  const localPath = path.resolve(process.cwd(), 'firebase-admin.json');
  if (fs.existsSync(localPath)) {
    try {
      const raw = fs.readFileSync(localPath, 'utf8');
      return JSON.parse(raw);
    } catch (e) {
      console.error('[notify] Failed to parse firebase-admin.json:', e.message || e);
    }
  }

  return null;
}

function ensureInit() {
  if (initialized) return true;
  const creds = tryLoadServiceAccount();
  if (!creds) {
    console.warn('[notify] No Firebase service account found; push notifications disabled');
    return false;
  }
  try {
    admin.initializeApp({
      credential: admin.credential.cert(creds),
    });
    initialized = true;
    return true;
  } catch (e) {
    console.error('[notify] Failed to init Firebase Admin:', e);
    return false;
  }
}

export async function sendDetectionNotification(detection, topic = 'alerts') {
  if (!ensureInit()) return { skipped: true };
  try {
    const message = {
      topic,
      notification: {
        title: 'Wildlife Alert',
        body: `Detection at ${detection.time}`,
      },
      data: {
        id: String(detection.id || ''),
        time: String(detection.time || ''),
        latitude: String(detection.latitude),
        longitude: String(detection.longitude),
        type: 'detection',
      },
      android: {
        priority: 'high',
        notification: {
          channelId: 'alerts',
          sound: 'default',
        },
      },
      apns: {
        payload: {
          aps: {
            sound: 'default',
            contentAvailable: true,
          },
        },
      },
    };
    const id = await admin.messaging().send(message);
    return { id };
  } catch (e) {
    console.error('[notify] sendDetectionNotification error:', e);
    return { error: String(e?.message || e) };
  }
}

export async function subscribeTokenToAlerts(token, topic = 'alerts') {
  if (!ensureInit()) return { skipped: true };
  try {
    const res = await admin.messaging().subscribeToTopic([token], topic);
    return res;
  } catch (e) {
    console.error('[notify] subscribe error:', e);
    return { error: String(e?.message || e) };
  }
}

// Debug helpers
export async function sendToToken(token, { title = 'Test Alert', body = 'Hello from backend', data = {} } = {}) {
  if (!ensureInit()) return { skipped: true };
  try {
    const message = {
      token,
      notification: { title, body },
      data: Object.fromEntries(Object.entries(data).map(([k, v]) => [k, String(v)])),
      android: { priority: 'high', notification: { channelId: 'alerts', sound: 'default' } },
      apns: { payload: { aps: { sound: 'default' } } },
    };
    const id = await admin.messaging().send(message);
    return { id };
  } catch (e) {
    console.error('[notify] sendToToken error:', e);
    return { error: String(e?.message || e) };
  }
}

export async function sendToTopic(topic = 'alerts', { title = 'Test Topic Alert', body = 'Hello subscribers', data = {} } = {}) {
  if (!ensureInit()) return { skipped: true };
  try {
    const message = {
      topic,
      notification: { title, body },
      data: Object.fromEntries(Object.entries(data).map(([k, v]) => [k, String(v)])),
      android: { priority: 'high', notification: { channelId: 'alerts', sound: 'default' } },
      apns: { payload: { aps: { sound: 'default' } } },
    };
    const id = await admin.messaging().send(message);
    return { id };
  } catch (e) {
    console.error('[notify] sendToTopic error:', e);
    return { error: String(e?.message || e) };
  }
}
