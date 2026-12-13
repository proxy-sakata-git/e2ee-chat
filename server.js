const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const crypto = require("crypto");

const app = express();
const PORT = process.env.PORT || 3000;

app.get("/", (_req, res) => {
  res.status(200).send("E2EE Relay Server running.");
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });

const rooms = new Map();
const FORWARD_TYPES = new Set([
  "signal",
  "call-offer",
  "call-answer",
  "ice-candidate",
  "call-end",
  "media-chunk",
  "pubkey",
  "cipher"
]);

function roomKey(roomId, passHash) {
  return crypto
    .createHash("sha256")
    .update(`${roomId}::${passHash || "nopass"}`)
    .digest("hex");
}

wss.on("connection", (ws) => {
  ws.id = crypto.randomUUID();
  ws.room = null;
  ws.lastMsgTime = 0;

  ws.on("message", (raw) => {
    const now = Date.now();
    if (now - ws.lastMsgTime < 15) return;
    ws.lastMsgTime = now;

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "ping") {
      if (ws.readyState === ws.OPEN) {
        ws.send(JSON.stringify({ type: "pong" }));
      }
      return;
    }

    if (msg.type === "join") {
      const roomId = typeof msg.roomId === "string" ? msg.roomId.trim() : "";
      const passHash = typeof msg.passHash === "string" ? msg.passHash : "";
      if (roomId.length < 4 || roomId.length > 128) {
        ws.send(JSON.stringify({ type: "error", message: "Invalid Room ID" }));
        return;
      }

      const key = roomKey(roomId, passHash);
      if (!rooms.has(key)) {
        rooms.set(key, new Set());
      }
      const peers = rooms.get(key);

      if (peers.size >= 2 && !peers.has(ws)) {
        ws.send(JSON.stringify({ type: "error", message: "Room full (max 2 peers)" }));
        return;
      }

      peers.add(ws);
      ws.room = key;
      ws.send(JSON.stringify({ type: "joined", count: peers.size, peerId: ws.id }));

      for (const peer of peers) {
        if (peer !== ws && peer.readyState === peer.OPEN) {
          peer.send(JSON.stringify({ type: "peer-joined", peerId: ws.id }));
          ws.send(JSON.stringify({ type: "peer-joined", peerId: peer.id }));
        }
      }
      return;
    }

    if (!ws.room || !rooms.has(ws.room)) return;
    const peers = rooms.get(ws.room);

    if (FORWARD_TYPES.has(msg.type)) {
      for (const peer of peers) {
        if (peer !== ws && peer.readyState === peer.OPEN) {
          peer.send(JSON.stringify({ ...msg, from: ws.id }));
        }
      }
    }
  });

  ws.on("close", () => {
    if (ws.room && rooms.has(ws.room)) {
      const peers = rooms.get(ws.room);
      peers.delete(ws);
      for (const peer of peers) {
        if (peer.readyState === peer.OPEN) {
          peer.send(JSON.stringify({ type: "peer-left", peerId: ws.id }));
        }
      }
      if (peers.size === 0) {
        rooms.delete(ws.room);
      }
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`E2EE Relay Server running on port ${PORT}`);
});
