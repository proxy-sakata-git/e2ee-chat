const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const app = express();
app.disable("x-powered-by");

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("X-Content-Type-Options", "nosniff");
  next();
});

// Simple health check + random room token generator
app.get("/", (req, res) => {
  res.send("E2EE Relay Server is running.");
});

app.get("/new-room", (req, res) => {
  const room = crypto.randomBytes(24).toString("base64url");
  res.json({ room });
});

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: 64 * 1024, // Max 64KB per message
});

// rooms: roomId -> { peers: Set<WebSocket>, passcodeHash: string | null }
const rooms = new Map();

// ipTracker: ip -> { conns: number[], msgs: number[], fails: number }
const ipTracker = new Map();

function getIp(req) {
  const xff = req.headers["x-forwarded-for"];
  if (typeof xff === "string" && xff.length > 0) {
    return xff.split(",")[0].trim();
  }
  return req.socket.remoteAddress || "unknown";
}

function cleanOld(arr, ms) {
  const cutoff = Date.now() - ms;
  while (arr.length > 0 && arr[0] < cutoff) arr.shift();
}

function sha256Hex(str) {
  return crypto.createHash("sha256").update(str, "utf8").digest("hex");
}

function safeCompareHex(aHex, bHex) {
  if (typeof aHex !== "string" || typeof bHex !== "string") return false;
  const aBuf = Buffer.from(aHex, "hex");
  const bBuf = Buffer.from(bHex, "hex");
  if (aBuf.length === 0 || aBuf.length !== bBuf.length) return false;
  return crypto.timingSafeEqual(aBuf, bBuf);
}

wss.on("connection", (ws, req) => {
  const ip = getIp(req);
  const now = Date.now();

  const tracker = ipTracker.get(ip) || { conns: [], msgs: [], fails: 0 };
  cleanOld(tracker.conns, 60_000);

  // Max 25 connections per minute per IP
  if (tracker.fails >= 10 || tracker.conns.length >= 25) {
    ws.close(1008, "Too many requests");
    return;
  }

  tracker.conns.push(now);
  ipTracker.set(ip, tracker);

  ws.roomId = null;
  ws.ip = ip;

  ws.on("message", (raw) => {
    const t = ipTracker.get(ws.ip);
    if (t) {
      cleanOld(t.msgs, 10_000);
      // Max 40 messages per 10 seconds
      if (t.msgs.length >= 40) {
        ws.send(JSON.stringify({ type: "error", message: "Slow down! Rate limit hit." }));
        return;
      }
      t.msgs.push(now);
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "join" && typeof msg.room === "string") {
      const roomId = msg.room.trim();
      if (roomId.length < 12 || roomId.length > 128) {
        ws.send(JSON.stringify({ type: "error", message: "Room ID kam se kam 12 characters ka rakhein." }));
        return;
      }

      const passHash =
        typeof msg.passcode === "string" && msg.passcode.trim().length > 0
          ? sha256Hex(msg.passcode.trim())
          : null;

      let room = rooms.get(roomId);
      if (!room) {
        room = { peers: new Set(), passcodeHash: passHash };
        rooms.set(roomId, room);
      } else if (room.passcodeHash) {
        if (!passHash || !safeCompareHex(room.passcodeHash, passHash)) {
          if (t) t.fails += 1;
          ws.send(JSON.stringify({ type: "error", message: "Galat room passcode!" }));
          return;
        }
      }

      if (room.peers.size >= 2) {
        ws.send(JSON.stringify({ type: "error", message: "Room full hai (sirf 2 log allowed)." }));
        return;
      }

      ws.roomId = roomId;
      room.peers.add(ws);

      ws.send(JSON.stringify({ type: "joined", count: room.peers.size }));

      for (const client of room.peers) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({ type: "peer-joined" }));
        }
      }
      return;
    }

    if ((msg.type === "pubkey" || msg.type === "cipher") && ws.roomId) {
      const room = rooms.get(ws.roomId);
      if (!room) return;

      for (const client of room.peers) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(msg));
        }
      }
    }
  });

  ws.on("close", () => {
    if (!ws.roomId) return;
    const room = rooms.get(ws.roomId);
    if (!room) return;

    room.peers.delete(ws);
    for (const client of room.peers) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(JSON.stringify({ type: "peer-left" }));
      }
    }
    if (room.peers.size === 0) {
      rooms.delete(ws.roomId);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`E2EE Relay Server running on port ${PORT}`);
});
