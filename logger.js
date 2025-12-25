import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LOG_DIR = path.join(__dirname, "logs");

const LogLevel = {
  DEBUG: "DEBUG",
  INFO: "INFO",
  WARN: "WARN",
  ERROR: "ERROR",
  TOOL: "TOOL",
  CHANGE: "CHANGE",
};

function getLogFilePath() {
  const date = new Date().toISOString().split("T")[0];
  return path.join(LOG_DIR, `mcp-${date}.log`);
}

function formatLogEntry(level, category, message, data = null) {
  return JSON.stringify({
    ts: new Date().toISOString(),
    level,
    category,
    message,
    ...(data && { data }),
  });
}

function writeLog(entry) {
  try {
    if (!fs.existsSync(LOG_DIR)) {
      fs.mkdirSync(LOG_DIR, { recursive: true });
    }
    fs.appendFileSync(getLogFilePath(), entry + "\n");
  } catch (e) {
    console.error("Log write failed:", e.message);
  }
}

export function logTool(name, args, result, durationMs, isError = false) {
  const entry = formatLogEntry(
    isError ? LogLevel.ERROR : LogLevel.TOOL,
    "tool_call",
    `${name}`,
    {
      args: sanitizeArgs(args),
      success: !isError,
      durationMs,
      result: truncateResult(result),
    }
  );
  writeLog(entry);
}

export function logChange(description, details = null) {
  const entry = formatLogEntry(LogLevel.CHANGE, "mcp_change", description, details);
  writeLog(entry);
}

export function logInfo(message, data = null) {
  const entry = formatLogEntry(LogLevel.INFO, "system", message, data);
  writeLog(entry);
}

export function logError(message, error = null) {
  const entry = formatLogEntry(LogLevel.ERROR, "system", message, {
    error: error?.message || String(error),
    stack: error?.stack?.split("\n").slice(0, 3).join("\n"),
  });
  writeLog(entry);
}

export function logDebug(message, data = null) {
  if (process.env.MCP_DEBUG) {
    const entry = formatLogEntry(LogLevel.DEBUG, "debug", message, data);
    writeLog(entry);
  }
}

function sanitizeArgs(args) {
  if (!args) return null;
  const sanitized = { ...args };
  if (sanitized.content && sanitized.content.length > 200) {
    sanitized.content = sanitized.content.substring(0, 200) + "...";
  }
  if (sanitized.text && sanitized.text.length > 200) {
    sanitized.text = sanitized.text.substring(0, 200) + "...";
  }
  return sanitized;
}

function truncateResult(result) {
  if (!result) return null;
  const str = typeof result === "string" ? result : JSON.stringify(result);
  return str.length > 300 ? str.substring(0, 300) + "..." : str;
}

export function logStartup(version) {
  logChange(`MCP Server started`, { version, pid: process.pid });
}

export function logShutdown() {
  logChange(`MCP Server stopped`, { pid: process.pid });
}

