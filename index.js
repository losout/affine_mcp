#!/usr/bin/env node
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";
import * as Y from "yjs";
import { nanoid } from "nanoid";
import { io } from "socket.io-client";
import { logTool, logChange, logInfo, logError, logStartup, logShutdown } from "./logger.js";

const MCP_VERSION = "2.11.0";

const AFFINE_URL = process.env.AFFINE_URL || "http://localhost:3010";
const AFFINE_EMAIL = process.env.AFFINE_EMAIL || "";
const AFFINE_PASSWORD = process.env.AFFINE_PASSWORD || "";

let sessionCookie = "";
let socketClient = null;

async function ensureAuth() {
  if (sessionCookie) return;
  if (!AFFINE_EMAIL || !AFFINE_PASSWORD) return;
  
  const response = await fetch(`${AFFINE_URL}/api/auth/sign-in`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email: AFFINE_EMAIL, password: AFFINE_PASSWORD }),
  });
  
  const cookies = response.headers.getSetCookie();
  sessionCookie = cookies.map(c => c.split(";")[0]).join("; ");
}

async function getSocketClient() {
  if (socketClient?.connected) return socketClient;
  
  await ensureAuth();
  
  return new Promise((resolve, reject) => {
    socketClient = io(AFFINE_URL, {
      path: "/socket.io",
      transports: ["polling", "websocket"],
      extraHeaders: sessionCookie ? { Cookie: sessionCookie } : {},
      withCredentials: true,
      reconnection: false,
    });
    
    socketClient.on("connect", () => {
      console.error("Socket.IO connected, id:", socketClient.id);
      resolve(socketClient);
    });
    
    socketClient.on("connect_error", (err) => {
      console.error("Socket.IO connect error:", err.message);
      reject(err);
    });
    
    setTimeout(() => {
      if (!socketClient.connected) {
        reject(new Error("Socket connection timeout"));
      }
    }, 10000);
  });
}

async function pushDocUpdate(workspaceId, docId, update, allowNotFound = false) {
  try {
    const socket = await getSocketClient();
    
    await new Promise((resolve, reject) => {
      socket.emit("space:join", { spaceType: "workspace", spaceId: workspaceId }, (response) => {
        if (response?.error) {
          reject(new Error(JSON.stringify(response.error)));
        } else {
          resolve(response);
        }
      });
    });
    
    const loadResult = await new Promise((resolve, reject) => {
      socket.emit("space:load-doc", {
        spaceType: "workspace",
        spaceId: workspaceId,
        docId: docId,
      }, (response) => {
        if (response?.error) {
          if (allowNotFound && response.error.name === "DOC_NOT_FOUND") {
            resolve({ notFound: true });
          } else {
            reject(new Error(JSON.stringify(response.error)));
          }
        } else {
          resolve(response);
        }
      });
    });
    
    await new Promise((resolve, reject) => {
      socket.emit("space:push-doc-update", {
        spaceType: "workspace",
        spaceId: workspaceId,
        docId: docId,
        update: Buffer.from(update).toString("base64"),
      }, (response) => {
        if (response?.error) {
          reject(new Error(JSON.stringify(response.error)));
        } else {
          resolve(response);
        }
      });
    });
    
    return true;
  } catch (err) {
    console.error("pushDocUpdate error:", err.message);
    return false;
  }
}

async function loadDocFromSocket(workspaceId, docId) {
  try {
    const socket = await getSocketClient();
    
    await new Promise((resolve, reject) => {
      socket.emit("space:join", { spaceType: "workspace", spaceId: workspaceId }, (response) => {
        if (response?.error) {
          reject(new Error(JSON.stringify(response.error)));
        } else {
          resolve(response);
        }
      });
    });
    
    const loadResult = await new Promise((resolve, reject) => {
      socket.emit("space:load-doc", {
        spaceType: "workspace",
        spaceId: workspaceId,
        docId: docId,
      }, (response) => {
        if (response?.error) {
          if (response.error.name === "DOC_NOT_FOUND") {
            resolve({ notFound: true });
          } else {
            reject(new Error(JSON.stringify(response.error)));
          }
        } else {
          resolve(response?.data || {});
        }
      });
    });
    
    return loadResult;
  } catch (err) {
    console.error("loadDocFromSocket error:", err.message);
    return null;
  }
}

function getHeaders(contentType = "application/json") {
  const headers = { "Content-Type": contentType };
  if (sessionCookie) {
    headers["Cookie"] = sessionCookie;
  }
  return headers;
}

async function graphqlRequest(query, variables = {}) {
  await ensureAuth();
  const response = await fetch(`${AFFINE_URL}/graphql`, {
    method: "POST",
    headers: getHeaders(),
    body: JSON.stringify({ query, variables }),
  });
  return response.json();
}

async function getDocBinary(workspaceId, docId) {
  await ensureAuth();
  const response = await fetch(
    `${AFFINE_URL}/api/workspaces/${workspaceId}/docs/${docId}`,
    { headers: getHeaders("application/octet-stream") }
  );
  if (!response.ok) return null;
  return Buffer.from(await response.arrayBuffer());
}

async function putDocBinary(workspaceId, docId, data) {
  await ensureAuth();
  const headers = {
    "Content-Type": "application/octet-stream",
    "Content-Length": String(data.length),
  };
  if (sessionCookie) {
    headers["Cookie"] = sessionCookie;
  }
  
  const response = await fetch(
    `${AFFINE_URL}/api/workspaces/${workspaceId}/docs/${docId}`,
    {
      method: "PUT",
      headers,
      body: data,
    }
  );
  
  if (!response.ok) {
    const text = await response.text().catch(() => "");
    console.error(`putDocBinary failed: ${response.status} ${response.statusText} - ${text}`);
  }
  
  return response.ok;
}

async function postDocUpdate(workspaceId, docId, data) {
  await ensureAuth();
  const headers = {
    "Content-Type": "application/octet-stream",
    "Content-Length": String(data.length),
  };
  if (sessionCookie) {
    headers["Cookie"] = sessionCookie;
  }
  
  const response = await fetch(
    `${AFFINE_URL}/api/workspaces/${workspaceId}/docs/${docId}`,
    {
      method: "POST",
      headers,
      body: data,
    }
  );
  
  if (!response.ok) {
    const text = await response.text().catch(() => "");
    console.error(`postDocUpdate failed: ${response.status} ${response.statusText} - ${text}`);
  }
  
  return response.ok;
}

function parseYDoc(buffer) {
  const doc = new Y.Doc();
  Y.applyUpdate(doc, new Uint8Array(buffer));
  return doc;
}

function extractDocContent(doc) {
  const blocks = doc.getMap("blocks");
  const result = { title: "", content: [], links: [], linkedDocIds: [] };
  
  blocks.forEach((block, key) => {
    if (!block) return;
    const flavour = block.get?.("sys:flavour");
    const props = {};
    let yText = null;
    
    block.forEach?.((value, propKey) => {
      if (propKey.startsWith("prop:")) {
        const propName = propKey.slice(5);
        if (value instanceof Y.Text) {
          props[propName] = value.toString();
          if (propName === "text") {
            yText = value;
          }
        } else if (value instanceof Y.Array) {
          props[propName] = value.toArray();
        } else {
          props[propName] = value;
        }
      }
    });
    
    if (flavour === "affine:page" && props.title) {
      result.title = props.title;
    } else if (flavour === "affine:paragraph" && props.text) {
      result.content.push({ type: "paragraph", text: props.text, blockId: key });
    } else if (flavour === "affine:list" && props.text) {
      result.content.push({ type: "list", text: props.text, blockId: key });
    } else if (flavour === "affine:code" && props.text) {
      result.content.push({ type: "code", text: props.text, language: props.language, blockId: key });
    }
    
    if (yText) {
      const delta = yText.toDelta();
      for (const d of delta) {
        if (d.attributes?.reference?.type === "LinkedPage" && d.attributes?.reference?.pageId) {
          result.linkedDocIds.push(d.attributes.reference.pageId);
        }
      }
    }
    
    const text = props.text || "";
    const linkMatches = text.matchAll(/\[\[([^\]]+)\]\]/g);
    for (const match of linkMatches) {
      result.links.push(match[1]);
    }
  });
  
  return result;
}

function createNewDoc(title, content = "") {
  const doc = new Y.Doc();
  const blocks = doc.getMap("blocks");
  
  const pageId = nanoid(10);
  const noteId = nanoid(10);
  const surfaceId = nanoid(10);
  const paragraphId = nanoid(10);
  
  const pageBlock = new Y.Map();
  pageBlock.set("sys:id", pageId);
  pageBlock.set("sys:flavour", "affine:page");
  pageBlock.set("sys:version", 2);
  
  const titleText = new Y.Text();
  titleText.insert(0, title);
  pageBlock.set("prop:title", titleText);
  
  const children = new Y.Array();
  children.push([surfaceId, noteId]);
  pageBlock.set("sys:children", children);
  
  blocks.set(pageId, pageBlock);
  
  const surfaceBlock = new Y.Map();
  surfaceBlock.set("sys:id", surfaceId);
  surfaceBlock.set("sys:flavour", "affine:surface");
  surfaceBlock.set("sys:version", 5);
  surfaceBlock.set("sys:children", new Y.Array());
  blocks.set(surfaceId, surfaceBlock);
  
  const noteBlock = new Y.Map();
  noteBlock.set("sys:id", noteId);
  noteBlock.set("sys:flavour", "affine:note");
  noteBlock.set("sys:version", 1);
  
  const noteChildren = new Y.Array();
  noteChildren.push([paragraphId]);
  noteBlock.set("sys:children", noteChildren);
  blocks.set(noteId, noteBlock);
  
  const paragraphBlock = new Y.Map();
  paragraphBlock.set("sys:id", paragraphId);
  paragraphBlock.set("sys:flavour", "affine:paragraph");
  paragraphBlock.set("sys:version", 1);
  paragraphBlock.set("prop:type", "text");
  
  const paragraphText = new Y.Text();
  paragraphText.insert(0, content);
  paragraphBlock.set("prop:text", paragraphText);
  paragraphBlock.set("sys:children", new Y.Array());
  blocks.set(paragraphId, paragraphBlock);
  
  return { doc, pageId };
}

function appendParagraphToDoc(existingDoc, text) {
  const blocks = existingDoc.getMap("blocks");
  const paragraphId = nanoid(10);
  
  let noteId = null;
  blocks.forEach((block, key) => {
    if (block.get?.("sys:flavour") === "affine:note") {
      noteId = key;
    }
  });
  
  if (!noteId) return false;
  
  const paragraphBlock = new Y.Map();
  paragraphBlock.set("sys:id", paragraphId);
  paragraphBlock.set("sys:flavour", "affine:paragraph");
  paragraphBlock.set("sys:version", 1);
  paragraphBlock.set("prop:type", "text");
  
  const paragraphText = new Y.Text();
  paragraphText.insert(0, text);
  paragraphBlock.set("prop:text", paragraphText);
  paragraphBlock.set("sys:children", new Y.Array());
  blocks.set(paragraphId, paragraphBlock);
  
  const noteBlock = blocks.get(noteId);
  const noteChildren = noteBlock.get("sys:children");
  noteChildren.push([paragraphId]);
  
  return true;
}

function createLinkedPageDelta(targetDocId) {
  return [
    { insert: " ", attributes: { reference: { type: "LinkedPage", pageId: targetDocId } } }
  ];
}

function applyDeltaToYText(yText, delta) {
  let offset = 0;
  for (const op of delta) {
    if (op.insert) {
      if (op.attributes) {
        yText.insert(offset, op.insert, op.attributes);
      } else {
        yText.insert(offset, op.insert);
      }
      offset += op.insert.length;
    }
  }
}

const server = new Server(
  { name: "affine-mcp-server", version: "2.13.0" },
  { capabilities: { tools: {}, resources: {} } }
);

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: [
    {
      name: "list_workspaces",
      description: "列出所有 AFFiNE 工作区",
      inputSchema: { type: "object", properties: {} },
    },
    {
      name: "create_workspace",
      description: "创建新工作区",
      inputSchema: { type: "object", properties: {} },
    },
    {
      name: "list_docs",
      description: "列出工作区中的文档",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
        },
        required: ["workspaceId"],
      },
    },
    {
      name: "get_doc",
      description: "获取文档详情（标题、摘要、创建时间等）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
        },
        required: ["workspaceId", "docId"],
      },
    },
    {
      name: "get_doc_content",
      description: "获取文档完整内容（包括标题、段落、列表等）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
        },
        required: ["workspaceId", "docId"],
      },
    },
    {
      name: "create_doc",
      description: "创建新文档",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          title: { type: "string", description: "文档标题" },
          content: { type: "string", description: "文档初始内容（可选）" },
        },
        required: ["workspaceId", "title"],
      },
    },
    {
      name: "append_to_doc",
      description: "向文档追加段落",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          text: { type: "string", description: "要追加的文本内容" },
        },
        required: ["workspaceId", "docId", "text"],
      },
    },
    {
      name: "update_doc_title",
      description: "更新文档标题",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          title: { type: "string", description: "新标题" },
        },
        required: ["workspaceId", "docId", "title"],
      },
    },
    {
      name: "create_link",
      description: "在文档中创建真正的双向链接引用（AFFiNE原生LinkedPage格式）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "源文档 ID" },
          targetDocId: { type: "string", description: "目标文档 ID（必须是有效的文档ID）" },
          prefixText: { type: "string", description: "链接前的文本（可选）" },
        },
        required: ["workspaceId", "docId", "targetDocId"],
      },
    },
    {
      name: "replace_doc_content",
      description: "完全替换文档内容（保留标题，清空原内容后写入新内容）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          content: { type: "string", description: "新的文档内容（Markdown格式，用\\n分隔段落）" },
        },
        required: ["workspaceId", "docId", "content"],
      },
    },
    {
      name: "search_docs",
      description: "搜索文档（在标题和摘要中搜索关键词）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          query: { type: "string", description: "搜索关键词" },
        },
        required: ["workspaceId", "query"],
      },
    },
    {
      name: "delete_workspace",
      description: "删除工作区",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
        },
        required: ["workspaceId"],
      },
    },
    {
      name: "delete_doc",
      description: "删除文档（移入回收站）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
        },
        required: ["workspaceId", "docId"],
      },
    },
    {
      name: "move_doc_to_folder",
      description: "移动文档到指定文件夹",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          folderId: { type: "string", description: "目标文件夹 ID（可通过 list_folders 获取）" },
        },
        required: ["workspaceId", "docId", "folderId"],
      },
    },
    {
      name: "list_folders",
      description: "列出工作区中的所有文件夹",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
        },
        required: ["workspaceId"],
      },
    },
    {
      name: "create_folder",
      description: "创建新文件夹",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          folderName: { type: "string", description: "文件夹名称" },
          parentFolderId: { type: "string", description: "父文件夹 ID（可选，不填则创建在根目录）" },
        },
        required: ["workspaceId", "folderName"],
      },
    },
    {
      name: "insert_linked_reference",
      description: "在文档指定块中插入真正的双向链接引用",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          blockId: { type: "string", description: "要插入链接的块 ID" },
          targetDocId: { type: "string", description: "目标文档 ID" },
          position: { type: "number", description: "插入位置（字符偏移量，默认末尾）" },
        },
        required: ["workspaceId", "docId", "blockId", "targetDocId"],
      },
    },
    {
      name: "set_doc_mode",
      description: "设置文档显示模式（page普通文档 或 edgeless无界画布）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          mode: { type: "string", enum: ["page", "edgeless"], description: "文档模式：page(普通页面) 或 edgeless(无界画布)" },
        },
        required: ["workspaceId", "docId", "mode"],
      },
    },
    {
      name: "add_inline_link",
      description: "在段落文本末尾添加一个真正的文档链接引用",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "源文档 ID" },
          targetDocId: { type: "string", description: "目标文档 ID" },
          text: { type: "string", description: "链接前的描述文本（可选）" },
        },
        required: ["workspaceId", "docId", "targetDocId"],
      },
    },
    {
      name: "append_to_journal",
      description: "向指定日期的日记追加内容",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          date: { type: "string", description: "日期，格式 YYYY-MM-DD（可选，默认今天）" },
          text: { type: "string", description: "要追加的文本内容" },
        },
        required: ["workspaceId", "text"],
      },
    },
    {
      name: "create_journal",
      description: "创建指定日期的日记（设置 journal 属性使其在 Journals 视图中显示）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          date: { type: "string", description: "日期，格式 YYYY-MM-DD（可选，默认今天）" },
          content: { type: "string", description: "初始内容（可选）" },
        },
        required: ["workspaceId"],
      },
    },
    {
      name: "list_tags",
      description: "列出工作区中的所有标签",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
        },
        required: ["workspaceId"],
      },
    },
    {
      name: "create_tag",
      description: "创建新标签",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          name: { type: "string", description: "标签名称" },
          color: { type: "string", description: "标签颜色（可选）：red, orange, yellow, green, blue, purple, grey" },
        },
        required: ["workspaceId", "name"],
      },
    },
    {
      name: "set_doc_tags",
      description: "设置文档的标签（替换现有标签）",
      inputSchema: {
        type: "object",
        properties: {
          workspaceId: { type: "string", description: "工作区 ID" },
          docId: { type: "string", description: "文档 ID" },
          tagIds: { type: "array", items: { type: "string" }, description: "标签 ID 数组（可通过 list_tags 获取）" },
        },
        required: ["workspaceId", "docId", "tagIds"],
      },
    },
  ],
}));

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  const { name, arguments: args } = request.params;
  const startTime = Date.now();

  try {
    const result = await executeToolCall(name, args);
    const duration = Date.now() - startTime;
    logTool(name, args, result?.content?.[0]?.text?.substring(0, 100), duration, result?.isError);
    return result;
  } catch (error) {
    const duration = Date.now() - startTime;
    logTool(name, args, error.message, duration, true);
    logError(`Tool ${name} failed`, error);
    return {
      content: [{ type: "text", text: `Tool: ${name}, Error: ${error.message}` }],
      isError: true,
    };
  }
});

async function executeToolCall(name, args) {
  switch (name) {
      case "list_workspaces": {
        const result = await graphqlRequest(`
          query {
            workspaces {
              id
              createdAt
              public
              team
            }
          }
        `);
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(result.data?.workspaces || [], null, 2)}` }],
        };
      }

      case "create_workspace": {
        const result = await graphqlRequest(`
          mutation {
            createWorkspace {
              id
            }
          }
        `);
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(result.data?.createWorkspace || result.errors, null, 2)}` }],
        };
      }

      case "delete_workspace": {
        const result = await graphqlRequest(
          `mutation($id: String!) {
            deleteWorkspace(id: $id)
          }`,
          { id: args.workspaceId }
        );
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(result.data || result.errors, null, 2)}` }],
        };
      }

      case "list_docs": {
        const result = await graphqlRequest(
          `query($workspaceId: String!) {
            workspace(id: $workspaceId) {
              docs(pagination: {first: 100}) {
                edges {
                  node {
                    id
                    title
                    summary
                    mode
                    updatedAt
                  }
                }
              }
            }
          }`,
          { workspaceId: args.workspaceId }
        );
        const edges = result.data?.workspace?.docs?.edges || [];
        
        const docs = await Promise.all(
          edges.map(async (e) => {
            const docBinary = await getDocBinary(args.workspaceId, e.node.id);
            if (docBinary) {
              try {
                const yDoc = parseYDoc(docBinary);
                const content = extractDocContent(yDoc);
                return { ...e.node, title: content.title || e.node.title, extractedLinks: content.links };
              } catch {
                return e.node;
              }
            }
            return e.node;
          })
        );
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(docs, null, 2)}` }],
        };
      }

      case "get_doc": {
        const result = await graphqlRequest(
          `query($workspaceId: String!, $docId: String!) {
            workspace(id: $workspaceId) {
              doc(docId: $docId) {
                id
                title
                summary
                mode
                createdAt
                updatedAt
              }
            }
          }`,
          { workspaceId: args.workspaceId, docId: args.docId }
        );
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(result.data?.workspace?.doc || {}, null, 2)}` }],
        };
      }

      case "get_doc_content": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const content = extractDocContent(yDoc);
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(content, null, 2)}` }],
        };
      }

      case "create_doc": {
        try {
          const docId = nanoid(10);
          
          const ydoc = new Y.Doc();
          const blocks = ydoc.getMap("blocks");
          const pageId = nanoid(10);
          const page = new Y.Map();
          page.set("sys:id", pageId);
          page.set("sys:flavour", "affine:page");
          page.set("sys:version", 2);
          const titleText = new Y.Text();
          titleText.insert(0, args.title || "Untitled");
          page.set("prop:title", titleText);
          const children = new Y.Array();
          page.set("sys:children", children);
          blocks.set(pageId, page);
          
          const surfaceId = nanoid(10);
          const surface = new Y.Map();
          surface.set("sys:id", surfaceId);
          surface.set("sys:flavour", "affine:surface");
          surface.set("sys:children", new Y.Array());
          blocks.set(surfaceId, surface);
          children.push([surfaceId]);
          
          const noteId = nanoid(10);
          const note = new Y.Map();
          note.set("sys:id", noteId);
          note.set("sys:flavour", "affine:note");
          note.set("sys:version", 1);
          note.set("prop:displayMode", "both");
          note.set("prop:xywh", "[0,0,800,600]");
          note.set("prop:index", "a0");
          note.set("prop:background", "--affine-note-background-white");
          const noteChildren = new Y.Array();
          note.set("sys:children", noteChildren);
          blocks.set(noteId, note);
          children.push([noteId]);
          
          if (args.content) {
            const paraId = nanoid(10);
            const para = new Y.Map();
            para.set("sys:id", paraId);
            para.set("sys:flavour", "affine:paragraph");
            para.set("sys:version", 1);
            para.set("sys:children", new Y.Array());
            para.set("prop:type", "text");
            const ptext = new Y.Text();
            ptext.insert(0, args.content);
            para.set("prop:text", ptext);
            blocks.set(paraId, para);
            noteChildren.push([paraId]);
          }
          
          const docUpdate = Y.encodeStateAsUpdate(ydoc);
          let success = await pushDocUpdate(args.workspaceId, docId, docUpdate, true);
          
          if (!success) {
            throw new Error("Failed to create document content");
          }
          
          const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
          if (!rootDocBinary) {
            throw new Error("Cannot access workspace rootDoc");
          }
          
          const rootDoc = parseYDoc(rootDocBinary);
          const beforeState = Y.encodeStateVector(rootDoc);
          const meta = rootDoc.getMap("meta");
          const pages = meta.get("pages");
          const spaces = rootDoc.getMap("spaces");
          
          rootDoc.transact(() => {
            const pageEntry = new Y.Map();
            pageEntry.set("id", docId);
            pageEntry.set("title", args.title || "Untitled");
            pageEntry.set("createDate", Date.now());
            pageEntry.set("tags", new Y.Array());
            pages.push([pageEntry]);
            spaces.set(docId, new Y.Map());
          });
          
          const rootUpdate = Y.encodeStateAsUpdate(rootDoc, beforeState);
          success = await pushDocUpdate(args.workspaceId, args.workspaceId, rootUpdate);
          
          if (success) {
            return {
              content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId, title: args.title || "Untitled" }, null, 2)}` }],
            };
          } else {
            throw new Error("Failed to update workspace pages list");
          }
        } catch (error) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: ${error.message}` }],
            isError: true,
          };
        }
      }

      case "append_to_doc": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const appendSuccess = appendParagraphToDoc(yDoc, args.text);
        
        if (appendSuccess) {
          const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
          let pushSuccess = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
          if (!pushSuccess) {
            pushSuccess = await putDocBinary(args.workspaceId, args.docId, Buffer.from(Y.encodeStateAsUpdate(yDoc)));
          }
          
          if (pushSuccess) {
            return {
              content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId }, null, 2)}` }],
            };
          }
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to append to document` }],
          isError: true,
        };
      }

      case "update_doc_title": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const blocks = yDoc.getMap("blocks");
        
        let updated = false;
        blocks.forEach((block) => {
          if (block.get?.("sys:flavour") === "affine:page") {
            const titleText = block.get("prop:title");
            if (titleText instanceof Y.Text) {
              titleText.delete(0, titleText.length);
              titleText.insert(0, args.title);
              updated = true;
            }
          }
        });
        
        if (updated) {
          const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
          let pushSuccess = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
          if (!pushSuccess) {
            pushSuccess = await putDocBinary(args.workspaceId, args.docId, Buffer.from(Y.encodeStateAsUpdate(yDoc)));
          }
          
          if (pushSuccess) {
            return {
              content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId, newTitle: args.title }, null, 2)}` }],
            };
          }
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to update title` }],
          isError: true,
        };
      }

      case "create_link": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const blocks = yDoc.getMap("blocks");
        
        let noteId = null;
        blocks.forEach((block, key) => {
          if (block.get?.("sys:flavour") === "affine:note") {
            noteId = key;
          }
        });
        
        if (!noteId) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Note block not found` }],
            isError: true,
          };
        }
        
        const paragraphId = nanoid(10);
        const paragraphBlock = new Y.Map();
        paragraphBlock.set("sys:id", paragraphId);
        paragraphBlock.set("sys:flavour", "affine:paragraph");
        paragraphBlock.set("sys:version", 1);
        paragraphBlock.set("prop:type", "text");
        paragraphBlock.set("sys:children", new Y.Array());
        
        const paragraphText = new Y.Text();
        let offset = 0;
        if (args.prefixText) {
          paragraphText.insert(offset, args.prefixText);
          offset += args.prefixText.length;
        }
        paragraphText.insert(offset, " ", { reference: { type: "LinkedPage", pageId: args.targetDocId } });
        
        paragraphBlock.set("prop:text", paragraphText);
        blocks.set(paragraphId, paragraphBlock);
        
        const noteBlock = blocks.get(noteId);
        const noteChildren = noteBlock.get("sys:children");
        noteChildren.push([paragraphId]);
        
        const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
        let pushSuccess = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
        if (!pushSuccess) {
          pushSuccess = await putDocBinary(args.workspaceId, args.docId, Buffer.from(Y.encodeStateAsUpdate(yDoc)));
        }
        
        if (pushSuccess) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, targetDocId: args.targetDocId }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to create link` }],
          isError: true,
        };
      }

      case "replace_doc_content": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const blocks = yDoc.getMap("blocks");
        
        let noteId = null;
        let pageId = null;
        const blockIdsToRemove = [];
        
        blocks.forEach((block, key) => {
          const flavour = block.get?.("sys:flavour");
          if (flavour === "affine:note") {
            noteId = key;
          } else if (flavour === "affine:page") {
            pageId = key;
          } else if (flavour === "affine:paragraph" || flavour === "affine:list" || flavour === "affine:code") {
            blockIdsToRemove.push(key);
          }
        });
        
        if (!noteId) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Note block not found` }],
            isError: true,
          };
        }
        
        for (const blockId of blockIdsToRemove) {
          blocks.delete(blockId);
        }
        
        const noteBlock = blocks.get(noteId);
        const noteChildren = noteBlock.get("sys:children");
        while (noteChildren.length > 0) {
          noteChildren.delete(noteChildren.length - 1);
        }
        
        const lines = args.content.split("\n");
        for (const line of lines) {
          const paragraphId = nanoid(10);
          const paragraphBlock = new Y.Map();
          paragraphBlock.set("sys:id", paragraphId);
          paragraphBlock.set("sys:version", 1);
          paragraphBlock.set("sys:children", new Y.Array());
          
          if (line.startsWith("# ")) {
            paragraphBlock.set("sys:flavour", "affine:paragraph");
            paragraphBlock.set("prop:type", "h1");
            const text = new Y.Text();
            text.insert(0, line.slice(2));
            paragraphBlock.set("prop:text", text);
          } else if (line.startsWith("## ")) {
            paragraphBlock.set("sys:flavour", "affine:paragraph");
            paragraphBlock.set("prop:type", "h2");
            const text = new Y.Text();
            text.insert(0, line.slice(3));
            paragraphBlock.set("prop:text", text);
          } else if (line.startsWith("### ")) {
            paragraphBlock.set("sys:flavour", "affine:paragraph");
            paragraphBlock.set("prop:type", "h3");
            const text = new Y.Text();
            text.insert(0, line.slice(4));
            paragraphBlock.set("prop:text", text);
          } else if (line.startsWith("- ")) {
            paragraphBlock.set("sys:flavour", "affine:list");
            paragraphBlock.set("prop:type", "bulleted");
            const text = new Y.Text();
            text.insert(0, line.slice(2));
            paragraphBlock.set("prop:text", text);
          } else if (line.startsWith("```")) {
            continue;
          } else {
            paragraphBlock.set("sys:flavour", "affine:paragraph");
            paragraphBlock.set("prop:type", "text");
            const text = new Y.Text();
            text.insert(0, line);
            paragraphBlock.set("prop:text", text);
          }
          
          blocks.set(paragraphId, paragraphBlock);
          noteChildren.push([paragraphId]);
        }
        
        const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
        let pushSuccess = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
        if (!pushSuccess) {
          pushSuccess = await putDocBinary(args.workspaceId, args.docId, Buffer.from(Y.encodeStateAsUpdate(yDoc)));
        }
        
        if (pushSuccess) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to replace content` }],
          isError: true,
        };
      }

      case "search_docs": {
        const listResult = await graphqlRequest(
          `query($workspaceId: String!) {
            workspace(id: $workspaceId) {
              docs(pagination: {first: 100}) {
                edges { node { id } }
              }
            }
          }`,
          { workspaceId: args.workspaceId }
        );
        const edges = listResult.data?.workspace?.docs?.edges || [];
        const query = args.query.toLowerCase();
        const matches = [];
        
        for (const e of edges) {
          const docBinary = await getDocBinary(args.workspaceId, e.node.id);
          if (docBinary) {
            try {
              const yDoc = parseYDoc(docBinary);
              const content = extractDocContent(yDoc);
              
              const titleMatch = (content.title || "").toLowerCase().includes(query);
              const contentMatch = content.content.some(
                (c) => c.text && c.text.toLowerCase().includes(query)
              );
              
              if (titleMatch || contentMatch) {
                matches.push({
                  id: e.node.id,
                  title: content.title,
                  matchType: titleMatch ? "title" : "content",
                  preview: content.content.slice(0, 2).map(c => c.text).join("\n"),
                });
              }
            } catch {
              continue;
            }
          }
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(matches, null, 2)}` }],
        };
      }

      case "delete_doc": {
        try {
          const socket = await getSocketClient();
          
          await new Promise((resolve, reject) => {
            socket.emit("space:join", { spaceType: "workspace", spaceId: args.workspaceId }, (response) => {
              if (response?.error) reject(new Error(response.error));
              else resolve(response);
            });
          });
          
          socket.emit("space:delete-doc", {
            spaceType: "workspace",
            spaceId: args.workspaceId,
            docId: args.docId,
          });
          
          await new Promise(r => setTimeout(r, 500));
          
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId, message: "Document deleted" }, null, 2)}` }],
          };
        } catch (err) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: ${err.message}` }],
            isError: true,
          };
        }
      }

      case "list_folders": {
        const foldersDocId = `db$${args.workspaceId}$folders`;
        const folderBinary = await getDocBinary(args.workspaceId, foldersDocId);
        
        if (!folderBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: []` }],
          };
        }
        
        const folderDoc = parseYDoc(folderBinary);
        const folders = [];
        
        folderDoc.share.forEach((value, entryId) => {
          const entryMap = folderDoc.getMap(entryId);
          const type = entryMap.get("type");
          const data = entryMap.get("data");
          const parentId = entryMap.get("parentId");
          const deleted = entryMap.get("$$DELETED");
          
          if (type === "folder" && !deleted) {
            folders.push({
              id: entryId,
              name: data,
              parentId: parentId || null,
            });
          }
        });
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(folders, null, 2)}` }],
        };
      }

      case "create_folder": {
        const foldersDocId = `db$${args.workspaceId}$folders`;
        const folderBinary = await getDocBinary(args.workspaceId, foldersDocId);
        
        if (!folderBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Folders document not found` }],
            isError: true,
          };
        }
        
        const folderDoc = parseYDoc(folderBinary);
        const beforeState = Y.encodeStateVector(folderDoc);
        
        const folderId = nanoid(21);
        const folderEntry = folderDoc.getMap(folderId);
        folderEntry.set("id", folderId);
        folderEntry.set("parentId", args.parentFolderId || null);
        folderEntry.set("type", "folder");
        folderEntry.set("data", args.folderName);
        folderEntry.set("index", `a${Date.now().toString(36)}${nanoid(10)}`);
        
        const diffUpdate = Y.encodeStateAsUpdate(folderDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, foldersDocId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, folderId, folderName: args.folderName, parentFolderId: args.parentFolderId || null }, null, 2)}` }],
          };
        } else {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Failed to create folder` }],
            isError: true,
          };
        }
      }

      case "insert_linked_reference": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const blocks = yDoc.getMap("blocks");
        const targetBlock = blocks.get(args.blockId);
        
        if (!targetBlock) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Block not found` }],
            isError: true,
          };
        }
        
        const propText = targetBlock.get("prop:text");
        if (!(propText instanceof Y.Text)) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Block has no text property` }],
            isError: true,
          };
        }
        
        const position = args.position !== undefined ? args.position : propText.length;
        propText.insert(position, " ", { reference: { type: "LinkedPage", pageId: args.targetDocId } });
        
        const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
        let pushSuccess = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
        if (!pushSuccess) {
          pushSuccess = await putDocBinary(args.workspaceId, args.docId, Buffer.from(Y.encodeStateAsUpdate(yDoc)));
        }
        
        if (pushSuccess) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, blockId: args.blockId, targetDocId: args.targetDocId }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to insert link` }],
          isError: true,
        };
      }

      case "move_doc_to_folder": {
        const foldersDocId = `db$${args.workspaceId}$folders`;
        const folderBinary = await getDocBinary(args.workspaceId, foldersDocId);
        
        if (!folderBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Folders document not found` }],
            isError: true,
          };
        }
        
        const folderDoc = parseYDoc(folderBinary);
        const beforeState = Y.encodeStateVector(folderDoc);
        
        let existingEntryId = null;
        folderDoc.share.forEach((value, entryId) => {
          const entryMap = folderDoc.getMap(entryId);
          if (entryMap.get("type") === "doc" && entryMap.get("data") === args.docId) {
            existingEntryId = entryId;
          }
        });
        
        if (existingEntryId) {
          const entryMap = folderDoc.getMap(existingEntryId);
          entryMap.set("parentId", args.folderId);
        } else {
          const newEntryId = nanoid(21);
          const newEntry = folderDoc.getMap(newEntryId);
          newEntry.set("id", newEntryId);
          newEntry.set("parentId", args.folderId);
          newEntry.set("type", "doc");
          newEntry.set("data", args.docId);
          newEntry.set("index", `a${Date.now().toString(36)}${nanoid(10)}`);
        }
        
        const diffUpdate = Y.encodeStateAsUpdate(folderDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, foldersDocId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId, folderId: args.folderId }, null, 2)}` }],
          };
        } else {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Failed to move document` }],
            isError: true,
          };
        }
      }

      case "set_doc_mode": {
        const docPropsId = `db$${args.workspaceId}$docProperties`;
        const docPropsBinary = await getDocBinary(args.workspaceId, docPropsId);
        
        if (!docPropsBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: DocProperties not found` }],
            isError: true,
          };
        }
        
        const docPropsDoc = parseYDoc(docPropsBinary);
        const beforeState = Y.encodeStateVector(docPropsDoc);
        
        let propsMap = docPropsDoc.getMap(args.docId);
        if (!propsMap.get("id")) {
          propsMap.set("id", args.docId);
        }
        propsMap.set("primaryMode", args.mode);
        
        const diffUpdate = Y.encodeStateAsUpdate(docPropsDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, docPropsId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId, mode: args.mode }, null, 2)}` }],
          };
        } else {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Failed to set document mode` }],
            isError: true,
          };
        }
      }

      case "add_inline_link": {
        const docBinary = await getDocBinary(args.workspaceId, args.docId);
        if (!docBinary) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found` }],
            isError: true,
          };
        }
        
        const yDoc = parseYDoc(docBinary);
        const beforeState = Y.encodeStateVector(yDoc);
        const blocks = yDoc.getMap("blocks");
        
        let noteId = null;
        blocks.forEach((block, key) => {
          if (block.get?.("sys:flavour") === "affine:note") {
            noteId = key;
          }
        });
        
        if (!noteId) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Note block not found` }],
            isError: true,
          };
        }
        
        const paragraphId = nanoid(10);
        const paragraphBlock = new Y.Map();
        paragraphBlock.set("sys:id", paragraphId);
        paragraphBlock.set("sys:flavour", "affine:paragraph");
        paragraphBlock.set("sys:version", 1);
        paragraphBlock.set("prop:type", "text");
        paragraphBlock.set("sys:children", new Y.Array());
        
        const paragraphText = new Y.Text();
        if (args.text) {
          paragraphText.insert(0, args.text);
        }
        paragraphText.insert(paragraphText.length, " ", { 
          reference: { type: "LinkedPage", pageId: args.targetDocId } 
        });
        
        paragraphBlock.set("prop:text", paragraphText);
        blocks.set(paragraphId, paragraphBlock);
        
        const noteBlock = blocks.get(noteId);
        const noteChildren = noteBlock.get("sys:children");
        noteChildren.push([paragraphId]);
        
        const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, args.docId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, targetDocId: args.targetDocId }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to add inline link` }],
          isError: true,
        };
      }

      case "append_to_journal": {
        const date = args.date || new Date().toISOString().split("T")[0];
        const targetDate = new Date(date + "T00:00:00");
        const dayStart = targetDate.getTime();
        const dayEnd = dayStart + 24 * 60 * 60 * 1000;
        
        const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
        const rootDoc = parseYDoc(rootDocBinary);
        const meta = rootDoc.getMap("meta");
        const pages = meta.get("pages");
        
        let journalDocId = null;
        for (let i = 0; i < pages.length; i++) {
          const page = pages.get(i);
          const createDate = page.get("createDate");
          if (createDate >= dayStart && createDate < dayEnd) {
            const title = page.get("title");
            if (title === date) {
              journalDocId = page.get("id");
              break;
            }
          }
        }
        
        if (!journalDocId) {
          for (let i = 0; i < pages.length; i++) {
            const page = pages.get(i);
            const title = page.get("title");
            if (title === date) {
              journalDocId = page.get("id");
              break;
            }
          }
        }
        
        if (!journalDocId) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: No journal found for ${date}. Please create it in AFFiNE UI first (click the date in Journals view).` }],
            isError: true,
          };
        }
        
        const docBinary = await getDocBinary(args.workspaceId, journalDocId);
        const yDoc = parseYDoc(docBinary);
        const blocks = yDoc.getMap("blocks");
        
        let noteBlockId = null;
        for (const [id, block] of blocks.entries()) {
          if (block.get("sys:flavour") === "affine:note") {
            noteBlockId = id;
            break;
          }
        }
        
        if (!noteBlockId) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: No note block found in journal` }],
            isError: true,
          };
        }
        
        const beforeState = Y.encodeStateVector(yDoc);
        const paragraphId = nanoid(10);
        const paragraph = new Y.Map();
        paragraph.set("sys:id", paragraphId);
        paragraph.set("sys:flavour", "affine:paragraph");
        paragraph.set("sys:version", 1);
        paragraph.set("sys:children", new Y.Array());
        paragraph.set("prop:type", "text");
        const ptext = new Y.Text();
        ptext.insert(0, args.text);
        paragraph.set("prop:text", ptext);
        blocks.set(paragraphId, paragraph);
        
        const noteBlock = blocks.get(noteBlockId);
        const noteChildren = noteBlock.get("sys:children");
        noteChildren.push([paragraphId]);
        
        const diffUpdate = Y.encodeStateAsUpdate(yDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, journalDocId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: journalDocId, date }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to append to journal` }],
          isError: true,
        };
      }

      case "create_journal": {
        const date = args.date || new Date().toISOString().split("T")[0];
        
        const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
        const rootDoc = parseYDoc(rootDocBinary);
        const meta = rootDoc.getMap("meta");
        const pages = meta.get("pages");
        
        for (let i = 0; i < pages.length; i++) {
          const page = pages.get(i);
          const title = page.get("title");
          if (title === date && !page.get("trash")) {
            return {
              content: [{ type: "text", text: `Tool: ${name}, Error: Journal for ${date} already exists (docId: ${page.get("id")})` }],
              isError: true,
            };
          }
        }
        
        const { doc: newDoc, pageId } = createNewDoc(date, args.content || "");
        const docUpdate = Y.encodeStateAsUpdate(newDoc);
        const docCreated = await pushDocUpdate(args.workspaceId, pageId, docUpdate, true);
        
        if (!docCreated) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Failed to create journal document` }],
            isError: true,
          };
        }
        
        const beforeRootState = Y.encodeStateVector(rootDoc);
        const newPage = new Y.Map();
        newPage.set("id", pageId);
        newPage.set("title", date);
        newPage.set("createDate", Date.now());
        newPage.set("tags", new Y.Array());
        pages.push([newPage]);
        const rootDiffUpdate = Y.encodeStateAsUpdate(rootDoc, beforeRootState);
        await pushDocUpdate(args.workspaceId, args.workspaceId, rootDiffUpdate);
        
        const docPropsDocId = `db$${args.workspaceId}$docProperties`;
        let docPropsYDoc;
        try {
          const docPropsBinary = await getDocBinary(args.workspaceId, docPropsDocId);
          docPropsYDoc = parseYDoc(docPropsBinary);
        } catch (e) {
          docPropsYDoc = new Y.Doc();
        }
        
        const beforePropsState = Y.encodeStateVector(docPropsYDoc);
        
        const docMap = docPropsYDoc.getMap(pageId);
        docMap.set("id", pageId);
        docMap.set("primaryMode", "page");
        docMap.set("edgelessColorTheme", "light");
        docMap.set("journal", date);
        
        const propsDiffUpdate = Y.encodeStateAsUpdate(docPropsYDoc, beforePropsState);
        await pushDocUpdate(args.workspaceId, docPropsDocId, propsDiffUpdate, true);
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: pageId, date, journal: true }, null, 2)}` }],
        };
      }

      case "list_tags": {
        const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
        const rootDoc = parseYDoc(rootDocBinary);
        const meta = rootDoc.getMap("meta");
        const properties = meta.get("properties");
        
        const tags = [];
        if (properties) {
          const tagsMap = properties.get("tags");
          if (tagsMap) {
            const options = tagsMap.get("options");
            if (options) {
              for (let i = 0; i < options.length; i++) {
                const tag = options.get(i);
                tags.push({
                  id: tag.get("id"),
                  name: tag.get("value"),
                  color: tag.get("color"),
                });
              }
            }
          }
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify(tags, null, 2)}` }],
        };
      }

      case "create_tag": {
        const colorMap = {
          red: "var(--affine-palette-line-red)",
          orange: "var(--affine-palette-line-orange)",
          yellow: "var(--affine-palette-line-yellow)",
          green: "var(--affine-palette-line-green)",
          blue: "var(--affine-palette-line-blue)",
          purple: "var(--affine-palette-line-purple)",
          grey: "var(--affine-palette-line-grey)",
        };
        
        const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
        const rootDoc = parseYDoc(rootDocBinary);
        const meta = rootDoc.getMap("meta");
        
        let properties = meta.get("properties");
        if (!properties) {
          properties = new Y.Map();
          meta.set("properties", properties);
        }
        
        let tagsMap = properties.get("tags");
        if (!tagsMap) {
          tagsMap = new Y.Map();
          properties.set("tags", tagsMap);
        }
        
        let options = tagsMap.get("options");
        if (!options) {
          options = new Y.Array();
          tagsMap.set("options", options);
        }
        
        const beforeState = Y.encodeStateVector(rootDoc);
        
        const tagId = nanoid(21);
        const tagMap = new Y.Map();
        tagMap.set("id", tagId);
        tagMap.set("value", args.name);
        tagMap.set("color", colorMap[args.color] || colorMap.blue);
        tagMap.set("createDate", Date.now());
        tagMap.set("updateDate", Date.now());
        options.push([tagMap]);
        
        const diffUpdate = Y.encodeStateAsUpdate(rootDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, args.workspaceId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, tagId, name: args.name, color: args.color || "blue" }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to create tag` }],
          isError: true,
        };
      }

      case "set_doc_tags": {
        const rootDocBinary = await getDocBinary(args.workspaceId, args.workspaceId);
        const rootDoc = parseYDoc(rootDocBinary);
        const meta = rootDoc.getMap("meta");
        const pages = meta.get("pages");
        
        let targetPage = null;
        let targetIndex = -1;
        for (let i = 0; i < pages.length; i++) {
          const page = pages.get(i);
          if (page.get("id") === args.docId) {
            targetPage = page;
            targetIndex = i;
            break;
          }
        }
        
        if (!targetPage) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Error: Document not found: ${args.docId}` }],
            isError: true,
          };
        }
        
        const beforeState = Y.encodeStateVector(rootDoc);
        
        const tagsArray = new Y.Array();
        tagsArray.push(args.tagIds);
        targetPage.set("tags", tagsArray);
        
        const diffUpdate = Y.encodeStateAsUpdate(rootDoc, beforeState);
        const success = await pushDocUpdate(args.workspaceId, args.workspaceId, diffUpdate);
        
        if (success) {
          return {
            content: [{ type: "text", text: `Tool: ${name}, Result: ${JSON.stringify({ success: true, docId: args.docId, tagIds: args.tagIds }, null, 2)}` }],
          };
        }
        
        return {
          content: [{ type: "text", text: `Tool: ${name}, Error: Failed to set tags` }],
          isError: true,
        };
      }

      default:
        throw new Error(`Unknown tool: ${name}`);
    }
}

async function main() {
  const transport = new StdioServerTransport();
  await server.connect(transport);
  logStartup(MCP_VERSION);
  console.error(`AFFiNE MCP Server v${MCP_VERSION} running`);
  console.error(`Connected to: ${AFFINE_URL}`);
  
  process.on("SIGINT", () => {
    logShutdown();
    process.exit(0);
  });
  process.on("SIGTERM", () => {
    logShutdown();
    process.exit(0);
  });
}

main().catch((e) => {
  logError("MCP startup failed", e);
  console.error(e);
});
