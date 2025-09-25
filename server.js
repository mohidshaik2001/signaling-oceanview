import dotenv from "dotenv";
dotenv.config({
  path: "./.env.local",
});
import Logger from "./Logger.js";
import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import cors from "cors";

const wsPort = process.env.WS_PORT;
const apiPort = process.env.API_PORT;
const corsOrigin = process.env.CORS_ORIGIN;
const sfuServerUrl = process.env.SFU_SERVER_URL;

//logger instcne
const logger = new Logger("signalling", process.env.LOG_SERVER_URL);
//https server to handle signalling api requests

const apiApp = express();
apiApp.use(express.json({ limit: "16kb" }));
apiApp.use(express.urlencoded({ limit: "16kb", extended: true }));

apiApp.use(
  cors({
    origin: corsOrigin,
    methods: ["GET", "POST", "OPTIONS"],
    allowedHeaders: ["Origin", "Content-Type", "Accept", "Authorization"],
    credentials: true,
  })
);
apiApp.get("/", (req, res) => {
  res.send("Signaling server is here at your service");
});

apiApp.get("/signal/v1/checkRoomIsActive/:roomId", (req, res) => {
  logger.log("checkRoomIsActive is called");
  const roomId = req.params.roomId;
  const room = rooms.get(roomId);
  if (room) {
    res.json({ isActive: true });
  } else {
    res.json({ isActive: false });
  }
});

apiApp.post("/signal/v1/joinCall", async (req, res) => {
  const { roomId, callerDetails } = req.body;
  logger.log("joinCall is called", { roomId, callerDetails });

  const room = rooms.get(roomId);
  if (!room || room.size === 0) {
    // No one in the room, can't request to join
    return res.json({ success: false, message: "Room not active" });
  }

  // Create a unique request ID for this join request
  const requestId = `join_${nextJoinRequestId++}`;

  // Set up a Promise that will resolve when someone accepts this join request
  try {
    const result = await new Promise((resolve, reject) => {
      // Store the pending request
      if (!pendingJoinRequests.has(roomId)) {
        pendingJoinRequests.set(roomId, new Map());
      }

      // Set a timeout to auto-reject after 60 seconds
      const timer = setTimeout(() => {
        if (
          pendingJoinRequests.has(roomId) &&
          pendingJoinRequests.get(roomId).has(requestId)
        ) {
          pendingJoinRequests.get(roomId).delete(requestId);
          reject(new Error("Join request timed out"));
        }
      }, 60000); // 60 seconds timeout

      pendingJoinRequests.get(roomId).set(requestId, {
        callerDetails,
        resolve,
        reject,
        timer,
        timestamp: Date.now(),
      });

      // Notify all participants about the join request
      for (const socket of room) {
        if (socket.readyState === WebSocket.OPEN) {
          socket.send(
            JSON.stringify({
              type: "event:peerWishToJoinRoom",
              data: {
                callerDetails,
                requestId,
              },
            })
          );
        }
      }
    });

    // If we get here, someone accepted the request
    return res.json({ success: true, isAllowed: true });
  } catch (error) {
    // Join request was rejected or timed out
    return res.json({
      success: true,
      isAllowed: false,
      message: error.message || "Join request not accepted",
    });
  }
});

// Endpoint for accepting a join request
apiApp.post("/signal/v1/acceptJoinRequest", (req, res) => {
  const { roomId, requestId, acceptingPeerId } = req.body;
  logger.log("acceptJoinRequest called", {
    roomId,
    requestId,
    acceptingPeerId,
  });

  if (
    !pendingJoinRequests.has(roomId) ||
    !pendingJoinRequests.get(roomId).has(requestId)
  ) {
    return res.json({
      success: false,
      message: "Join request not found or already handled",
    });
  }

  const request = pendingJoinRequests.get(roomId).get(requestId);

  // Clear the timeout
  clearTimeout(request.timer);

  // Notify the requester that they've been accepted
  request.resolve({ accepted: true, acceptedBy: acceptingPeerId });

  // Remove the request from pending
  pendingJoinRequests.get(roomId).delete(requestId);

  // If no more pending requests for this room, clean up
  if (pendingJoinRequests.get(roomId).size === 0) {
    pendingJoinRequests.delete(roomId);
  }

  // Notify all participants that someone has been accepted
  const room = rooms.get(roomId);
  if (room) {
    for (const socket of room) {
      if (socket.readyState === WebSocket.OPEN) {
        socket.send(
          JSON.stringify({
            type: "event:joinRequestAccepted",
            data: {
              requestId,
              callerDetails: request.callerDetails,
              acceptedBy: acceptingPeerId,
            },
          })
        );
      }
    }
  }

  return res.json({ success: true });
});

// Endpoint for rejecting a join request
apiApp.post("/signal/v1/rejectJoinRequest", (req, res) => {
  const { roomId, requestId, rejectingPeerId } = req.body;
  logger.log("rejectJoinRequest called", {
    roomId,
    requestId,
    rejectingPeerId,
  });

  if (
    !pendingJoinRequests.has(roomId) ||
    !pendingJoinRequests.get(roomId).has(requestId)
  ) {
    return res.json({
      success: false,
      message: "Join request not found or already handled",
    });
  }

  const request = pendingJoinRequests.get(roomId).get(requestId);

  // Clear the timeout
  clearTimeout(request.timer);

  // Notify the requester that they've been rejected
  request.reject(new Error("Join request rejected"));

  // Remove the request from pending
  pendingJoinRequests.get(roomId).delete(requestId);

  // If no more pending requests for this room, clean up
  if (pendingJoinRequests.get(roomId).size === 0) {
    pendingJoinRequests.delete(roomId);
  }

  return res.json({ success: true });
});

apiApp.listen(apiPort, () => {
  console.log("Signaling api server started");
});

//ws server to handle peer to peer connections signaling

const app = express();
const signalingServer = http.createServer(app);

const wss = new WebSocketServer({ server: signalingServer }, () => {
  console.log("Signaling server started");
});

// Connect to SFU server
const sfuSocket = new WebSocket(sfuServerUrl);

// Handle SFU connection events
sfuSocket.addEventListener("open", () => {
  logger.log("Connected to SFU server");
});

sfuSocket.addEventListener("error", (error) => {
  logger.logd("SFU WebSocket error:", error);
  console.log("SFU WebSocket error:", error);
});

sfuSocket.addEventListener("close", (code, reason) => {
  logger.logd("Connection to SFU server closed", { code, reason });
  console.log(
    `Connection to SFU server closed, code: ${code}, reason: ${reason}`
  );
  // Could implement reconnection logic here if needed
});

const rooms = new Map();
const pending = new Map();
// Map to track pending join requests: roomId -> Map(requestId -> {callerDetails, resolve, reject, timer})
const pendingJoinRequests = new Map();
let nextId = 1;
let nextJoinRequestId = 1;

//handle messages from sfu server
sfuSocket.onmessage = (message) => {
  try {
    const msg = JSON.parse(message.data);
    if (msg.id && (msg.ok === true || msg.ok === false)) {
      logger.logd("message from SFU server", {
        id: msg.id,
        ok: msg.ok,
      });
      const p = pending.get(msg.id);
      if (p) {
        pending.delete(msg.id);
        if (msg.ok) {
          p.resolve(msg.data);
        } else {
          p.reject(new Error(msg.error || "error"));
        }
        return;
      }
    }

    if (
      msg.type === "event:newProducer" ||
      msg.type === "event:producerClosed"
    ) {
      logger.logd("message from SFU server", {
        type: msg.type,
      });
      const { roomId, peerId, producerId, kind, source } = msg.payload;
      const socketConnections = rooms.get(roomId);
      if (socketConnections) {
        for (const socket of socketConnections) {
          if (socket.readyState === WebSocket.OPEN) {
            try {
              socket.send(
                JSON.stringify({
                  type: msg.type,
                  data: { peerId, producerId, kind, source },
                })
              );
            } catch (error) {
              console.error("Error sending to client", error);
            }
          }
        }
      }
    }
  } catch (error) {
    logger.logd("Error processing SFU message:", error.stack);
  }
};

//send message to sfu server => function
function sfuRequest(type, data = {}) {
  return new Promise((resolve, reject) => {
    // Check SFU connection state
    let id;
    try {
      if (sfuSocket.readyState !== WebSocket.OPEN) {
        return reject(new Error("SFU WebSocket is not connected"));
      }

      id = (nextId++).toString();
      const payload = { id, type, data };

      logger.logd("message to SFU server", { id, type });
      sfuSocket.send(JSON.stringify(payload));

      // Store the promise handlers
      pending.set(id, { resolve, reject });

      // Set timeout to avoid hanging promises
      setTimeout(() => {
        if (pending.has(id)) {
          pending.delete(id);
          reject(new Error("SFU request timeout"));
        }
      }, 10000);
    } catch (error) {
      logger.logd("Error in sfuRequest ", error.stack);
      // Handle send errors
      pending.delete(id);
      reject(new Error(`Failed to send request to SFU: ${error.message}`));
    }
  });
}

//fucntions to add and remove a ws from room

function addPeerToRoom(roomId, ws) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
  }
  rooms.get(roomId).add(ws);
}

function removePeerFromRoom(roomId, ws) {
  const room = rooms.get(roomId);
  if (room) {
    room.delete(ws);
    if (room.size === 0) {
      rooms.delete(roomId);
    }
  }
}

//handle messages from clients
wss.on("connection", (ws) => {
  // Handle client WebSocket close
  logger.log("New client connected to sigserv");

  ws.on("close", async () => {
    if (ws._roomId && ws._peerId) {
      try {
        // Tell SFU to clean up the peer's resources
        await sfuRequest("leave", {
          roomId: ws._roomId,
          peerId: ws._peerId,
        });

        // Clear any pending join requests from this room
        if (pendingJoinRequests.has(ws._roomId)) {
          for (const [requestId, request] of pendingJoinRequests
            .get(ws._roomId)
            .entries()) {
            clearTimeout(request.timer);
          }
          pendingJoinRequests.delete(ws._roomId);
        }

        // Notify other peers in the room
        const socketConnections = rooms.get(ws._roomId);
        if (socketConnections) {
          for (const socket of socketConnections) {
            if (socket !== ws && socket.readyState === WebSocket.OPEN) {
              try {
                socket.send(
                  JSON.stringify({
                    type: "event:peerLeft",
                    data: { peerId: ws._peerId },
                  })
                );
              } catch (error) {
                console.error("Error notifying peer left", error);
              }
            }
          }
        }

        // Remove the peer from our room tracking
        removePeerFromRoom(ws._roomId, ws);
      } catch (error) {
        console.error("Error handling peer disconnect", error);
      }
    }
  });

  ws.onmessage = async (event) => {
    const msg = JSON.parse(event.data);
    const { id, type, data } = msg;

    logger.logd("message from client", { id, type });

    //receive msg ={id,type,data} send reply {id,ok,data/error}

    try {
      switch (type) {
        //client joins SFU->register and send router rtc capabilities
        case "join": {
          const { roomId, peerId, peerName } = data;
          ws._roomId = roomId;
          ws._peerId = peerId;
          ws._peerName = peerName;

          await sfuRequest("join", {
            roomId,
            peerId,
            peerName,
          });

          const routerRtpCapabilities = await sfuRequest(
            "getRouterRtpCapabilities",
            {
              roomId,
            }
          );

          addPeerToRoom(roomId, ws);

          const conns = rooms.get(roomId);
          if (conns) {
            for (const c of conns) {
              if (c !== ws) {
                try {
                  c.send(
                    JSON.stringify({
                      type: "event:peerJoined",
                      data: { peerId, peerName },
                    })
                  );
                } catch (e) {}
              }
            }
          }

          ws.send(
            JSON.stringify({
              id,
              ok: true,
              data: { routerRtpCapabilities: routerRtpCapabilities },
            })
          );
          break;
        }

        //client sends its own rtp capabilities to sfu
        case "setRtpCapabilities": {
          const { roomId, peerId, rtpCapabilities } = data;
          await sfuRequest("join", {
            roomId,
            peerId,
            rtpCapabilities,
          });
          ws.send(JSON.stringify({ id, ok: true, data: { ok: true } }));
          break;
        }

        //create transport
        case "createTransport": {
          const { roomId, peerId, direction } = data;
          const transportParams = await sfuRequest("createTransport", {
            roomId,
            peerId,
            direction,
          });
          ws.send(
            JSON.stringify({
              id,
              ok: true,
              data: { transportParams },
            })
          );
          break;
        }

        //connect transport
        case "connectTransport": {
          const { roomId, peerId, transportId, dtlsParameters } = data;
          await sfuRequest("connectTransport", {
            roomId,
            peerId,
            transportId,
            dtlsParameters,
          });
          ws.send(JSON.stringify({ id, ok: true, data: { ok: true } }));
          break;
        }

        //produce
        case "produce": {
          const { roomId, peerId, transportId, kind, rtpParameters, appData } =
            data;
          const res = await sfuRequest("produce", {
            roomId,
            peerId,
            transportId,
            kind,
            rtpParameters,
            appData,
          });
          ws.send(
            JSON.stringify({
              id,
              ok: true,
              data: res,
            })
          );
          break;
        }
        case "pauseProducer": {
          const { roomId, peerId, producerId } = data;
          await sfuRequest("pauseProducer", {
            roomId,
            peerId,
            producerId,
          });
          ws.send(JSON.stringify({ id, ok: true, data: { ok: true } }));

          const conns = rooms.get(roomId);
          if (conns) {
            for (const c of conns) {
              if (c !== ws) {
                try {
                  c.send(
                    JSON.stringify({
                      type: "event:producerPaused",
                      data: { peerId, producerId },
                    })
                  );
                } catch (e) {}
              }
            }
          }
          break;
        }

        case "resumeProducer": {
          const { roomId, peerId, producerId } = data;
          await sfuRequest("resumeProducer", {
            roomId,
            peerId,
            producerId,
          });
          ws.send(JSON.stringify({ id, ok: true, data: { ok: true } }));

          const conns = rooms.get(roomId);
          if (conns) {
            for (const c of conns) {
              if (c !== ws) {
                try {
                  c.send(
                    JSON.stringify({
                      type: "event:producerResumed",
                      data: { peerId, producerId },
                    })
                  );
                } catch (e) {}
              }
            }
          }
          break;
        }
        //listProducer
        case "listProducers": {
          const list = await sfuRequest("listProducers", {
            roomId: data.roomId,
            peerId: data.peerId,
          });
          ws.send(JSON.stringify({ id, ok: true, data: list }));
          break;
        }

        //create consumer

        case "createConsumer": {
          const res = await sfuRequest("createConsumer", {
            roomId: data.roomId,
            peerId: data.peerId,
            producerId: data.producerId,
          });
          ws.send(
            JSON.stringify({
              id,
              ok: true,
              data: res,
            })
          );
          break;
        }

        //leave
        case "leave": {
          const { roomId, peerId } = data;
          await sfuRequest("leave", { roomId, peerId });
          removePeerFromRoom(roomId, ws);
          ws._roomId = null;
          ws._peerId = null;
          ws.send(JSON.stringify({ id, ok: true, data: { left: true } }));
          break;
        }

        // Handle producer closure request
        case "closeProducer": {
          const { roomId, peerId, producerId } = data;
          await sfuRequest("closeProducer", { roomId, peerId, producerId });
          ws.send(JSON.stringify({ id, ok: true, data: { closed: true } }));
          break;
        }

        default:
          ws.send(JSON.stringify({ id, ok: false, error: "unknown type" }));
          break;
      }
    } catch (error) {
      logger.logd("error in signaling", error.stack);
      ws.send(
        JSON.stringify({ id, ok: false, error: error.message || String(error) })
      );
    }
  };
});

signalingServer.listen(wsPort, () => {
  console.log("Signaling ws server started");
});
