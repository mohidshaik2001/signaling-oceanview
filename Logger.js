// logger.js

import path from "path";
import WebSocket from "ws";

export default class Logger {
  constructor(serviceName, wsUrl = "ws://localhost:4000") {
    this.serviceName = serviceName; // frontend, backend, signalling, sfu
    this.counter = 0;

    this.ws = new WebSocket(wsUrl);

    this.ws.onopen = () => {
      console.log(`[Logger] Connected to log server for ${this.serviceName}`);
    };

    this.ws.onerror = (err) => {
      console.error(`[Logger] WebSocket error:`, err.message);
    };

    // Reset counter every 10 seconds
    setInterval(() => {
      this.counter = 0;
      // console.log(`[Logger] Counter reset for service: ${this.serviceName}`);
    }, 10000);
  }

  // Get caller file + line number
  _getLineInfo() {
    try {
      const err = new Error();
      const stackLines = err.stack.split("\n");

      // Skip the first few lines that are from Logger.js
      for (const line of stackLines) {
        if (line.includes("Logger.js")) continue;

        // Try different stack trace patterns
        let match = line.match(/at\s+.*?\s+\((.*):(\d+):\d+\)/);
        if (!match) {
          match = line.match(/at\s+(.*):(\d+):\d+/);
        }

        if (match) {
          const fullPath = match[1];
          const fileName = path.basename(fullPath);
          return {
            file: fileName,
            line: parseInt(match[2], 10),
          };
        }
      }
      return { file: "unknown", line: "?" };
    } catch (error) {
      return { file: "unknown", line: "?" };
    }
  }

  // Helper to detect type of data
  _getType(data) {
    if (Array.isArray(data)) return "array";
    if (data === null) return "null";
    return typeof data;
  }

  // Simple log without data
  log(msg) {
    this.counter++;
    const { file, line } = this._getLineInfo();

    const logEntry = {
      globalStep: null, // log-server will assign
      localStep: this.counter,
      service: this.serviceName,
      msg,
      data: "",
      dataType: "none",
      file,
      line,
      timestamp: Date.now(),
    };

    this._send(logEntry);
  }

  // Log with data
  logd(msg, data) {
    this.counter++;
    const { file, line } = this._getLineInfo();

    const logEntry = {
      globalStep: null, // log-server will assign
      localStep: this.counter,
      service: this.serviceName,
      msg,
      data,
      dataType: this._getType(data),
      file,
      line,
      timestamp: Date.now(),
    };

    this._send(logEntry);
  }

  _send(logEntry) {
    // Add microsecond precision to the timestamp
    if (!logEntry.timestamp_micro) {
      const now = new Date();
      // Standard timestamp with ms precision
      logEntry.timestamp = now.getTime();
      // Add 3 random digits for microseconds (simulated since Node.js doesn't have native µs precision)
      // This ensures that even logs within the same millisecond get unique sequential timestamps
      const nano = process.hrtime();
      const microPart = String(nano[1]).substring(0, 3).padEnd(3, "0");
      logEntry.timestamp_micro = `${now.getTime()}:${microPart}`;
    }

    if (this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(logEntry));
    } else {
      console.log(`[Logger Fallback][${this.serviceName}]`, logEntry);
    }
  }
}
