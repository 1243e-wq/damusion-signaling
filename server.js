const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);

// In-memory registry of active WebSocket connections & pairing relationships.
// For multi-instance scaling, back this map with Redis Pub/Sub.
const clients = new Map(); // deviceId -> { ws, deviceName, networkType, authHash, pairedDevices: Set }

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ status: "ok", connectedDevices: clients.size }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("DAMUSION Worldwide Signaling Relay Active\n");
});

const wss = new WebSocketServer({ server });

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastPresence(deviceId, isOnline, networkType) {
  const origin = clients.get(deviceId);
  const targets = origin ? origin.pairedDevices : new Set();
  for (const [peerId, peer] of clients.entries()) {
    if (peer.pairedDevices.has(deviceId) || targets.has(peerId)) {
      sendJson(peer.ws, {
        type: "PRESENCE_UPDATE",
        deviceId,
        isOnline,
        networkType: networkType || "Internet",
      });
    }
  }
}

wss.on("connection", (ws) => {
  let registeredId = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    const type = msg.type;
    if (type === "REGISTER" && msg.deviceId) {
      registeredId = String(msg.deviceId);
      const pairedSet = new Set(Array.isArray(msg.pairedDevices) ? msg.pairedDevices : []);
      clients.set(registeredId, {
        ws,
        deviceName: msg.deviceName || registeredId,
        networkType: msg.networkType || "Internet",
        authHash: msg.authHash || "",
        pairedDevices: pairedSet,
      });

      // Notify caller of currently online paired peers
      for (const peerId of pairedSet) {
        const peer = clients.get(peerId);
        if (peer) {
          sendJson(ws, {
            type: "PRESENCE_UPDATE",
            deviceId: peerId,
            isOnline: true,
            networkType: peer.networkType,
          });
        }
      }
      broadcastPresence(registeredId, true, msg.networkType);
      return;
    }

    if (!registeredId) return;

    if (type === "HEARTBEAT") {
      const entry = clients.get(registeredId);
      if (entry) {
        entry.networkType = msg.networkType || entry.networkType;
      }
      return;
    }

    const targetId = msg.targetDeviceId;
    if (!targetId) return;
    const target = clients.get(targetId);
    const sender = clients.get(registeredId);

    // Track authorized pairing symmetry when approved
    if (type === "PAIR_APPROVE" && sender && target) {
      sender.pairedDevices.add(targetId);
      target.pairedDevices.add(registeredId);
    } else if (type === "REVOKE_DEVICE" && sender) {
      sender.pairedDevices.delete(targetId);
      if (target) target.pairedDevices.delete(registeredId);
    }

    // Relay signaling, pairing, and WebRTC messages to target device
    if (target) {
      sendJson(target.ws, msg);
    } else if (type === "MONITOR_REQUEST") {
      sendJson(ws, {
        type: "MONITOR_REJECT",
        fromDeviceId: targetId,
        sessionId: msg.sessionId,
        reason: "Target camera device is currently offline.",
      });
    }
  });

  ws.on("close", () => {
    if (registeredId) {
      broadcastPresence(registeredId, false, "Offline");
      clients.delete(registeredId);
    }
  });
});

server.listen(PORT, () => {
  console.log(`DAMUSION Signaling Server listening on port ${PORT}`);
});
