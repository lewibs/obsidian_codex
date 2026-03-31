import {
  App,
  ItemView,
  Notice,
  Plugin,
  PluginSettingTab,
  setIcon,
  Setting,
  TFile,
  WorkspaceLeaf,
} from "obsidian";
import { ChildProcessWithoutNullStreams, exec as execCallback, spawn } from "child_process";
import { EventEmitter } from "events";
import path from "path";
import { createInterface, Interface as ReadLineInterface } from "readline";
import { promisify } from "util";

const execAsync = promisify(execCallback);

const CODEX_CHAT_VIEW_TYPE = "codex-chat-view";
const PLUGIN_VERSION = "0.1.0";
const REQUEST_TIMEOUT_MS = 120_000;

type JsonRpcId = string | number;

type ReasoningEffort = "low" | "medium" | "high";
type ApprovalMode = "untrusted" | "on-failure" | "on-request" | "never";
type LogLevel = "debug" | "info" | "warn" | "error";
type ApprovalDecision = "accept" | "acceptForSession" | "decline" | "cancel";

interface ApprovalResponse {
  decision: ApprovalDecision;
}

interface JsonRpcRequest {
  id: JsonRpcId;
  method: string;
  params?: unknown;
}

interface JsonRpcResponse {
  id: JsonRpcId;
  result?: unknown;
  error?: {
    code: number;
    message: string;
    data?: unknown;
  };
}

interface CodexPluginSettings {
  codexPath: string;
  model: string;
  reasoningEffort: ReasoningEffort;
  approvalMode: ApprovalMode;
  includeActiveNoteByDefault: boolean;
  allowNonReferencedMarkdownEdits: boolean;
  autoConnect: boolean;
  logLevel: LogLevel;
}

interface ChatSessionState {
  threadId: string;
  title: string;
  status: string;
  createdAt: number;
  updatedAt: number;
}

interface TurnContext {
  turnId: string;
  referencedPaths: Set<string>;
  allowedMarkdownTargets: Set<string>;
  pendingApprovalIds: Set<string>;
}

interface FileChange {
  path: string;
  kind: string;
  diff: string;
}

interface PendingFileApproval {
  requestId: string;
  itemId: string;
  turnId?: string;
  changes: FileChange[];
  reason: string;
  createdAt: number;
}

interface PluginState {
  lastThreadId: string | null;
  sessions: ChatSessionState[];
}

interface PersistedPluginData {
  settings?: Partial<CodexPluginSettings>;
  state?: Partial<PluginState>;
}

const DEFAULT_SETTINGS: CodexPluginSettings = {
  codexPath: "codex",
  model: "gpt-5.4",
  reasoningEffort: "medium",
  approvalMode: "on-request",
  includeActiveNoteByDefault: true,
  allowNonReferencedMarkdownEdits: false,
  autoConnect: true,
  logLevel: "info",
};

const DEFAULT_STATE: PluginState = {
  lastThreadId: null,
  sessions: [],
};

interface PendingRequestEntry {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  timeout: NodeJS.Timeout;
}

class CodexProcessManager extends EventEmitter {
  private child: ChildProcessWithoutNullStreams | null = null;
  private rl: ReadLineInterface | null = null;
  private nextId = 1;
  private pendingRequests = new Map<JsonRpcId, PendingRequestEntry>();
  private serverRequestHandler: ((request: JsonRpcRequest) => Promise<unknown>) | null = null;
  private intentionalStop = false;
  private connected = false;
  private restartTimer: NodeJS.Timeout | null = null;
  private restartAttempts = 0;
  private lastStartConfig: { codexPath: string; cwd: string; logLevel: LogLevel } | null = null;

  setServerRequestHandler(handler: (request: JsonRpcRequest) => Promise<unknown>): void {
    this.serverRequestHandler = handler;
  }

  isConnected(): boolean {
    return this.connected;
  }

  async start(codexPath: string, cwd: string, logLevel: LogLevel): Promise<void> {
    if (this.connected) {
      return;
    }

    if (this.child) {
      this.cleanupChild(true);
    }

    this.intentionalStop = false;
    this.lastStartConfig = { codexPath, cwd, logLevel };

    if (this.restartTimer) {
      clearTimeout(this.restartTimer);
      this.restartTimer = null;
    }

    this.child = spawn(codexPath, ["app-server"], {
      cwd,
      shell: false,
      stdio: ["pipe", "pipe", "pipe"],
      env: process.env,
    });

    this.child.stderr.on("data", (chunk: Buffer) => {
      const text = chunk.toString().trim();
      if (text.length > 0) {
        this.emit("log", text);
      }
    });

    this.rl = createInterface({ input: this.child.stdout });
    this.rl.on("line", (line: string) => {
      void this.handleLine(line);
    });

    this.child.on("error", (error: Error) => {
      this.emit("error", error);
    });

    this.child.on("close", (code: number | null, signal: NodeJS.Signals | null) => {
      this.handleClose(code, signal);
    });

    try {
      await this.sendRequest("initialize", {
        clientInfo: {
          name: "obsidian_codex_chat",
          title: "Obsidian Codex Chat",
          version: PLUGIN_VERSION,
        },
        capabilities: {
          experimentalApi: true,
        },
      });

      this.sendNotification("initialized", {});

      this.connected = true;
      this.restartAttempts = 0;
      this.emit("connected");
    } catch (error) {
      this.emit("error", toError(error));
      this.cleanupChild(false);
      if (!this.intentionalStop) {
        this.scheduleRestart();
      }
      throw toError(error);
    }
  }

  stop(): void {
    this.intentionalStop = true;
    if (this.restartTimer) {
      clearTimeout(this.restartTimer);
      this.restartTimer = null;
    }
    this.cleanupChild(true);
  }

  async sendRequest<T>(method: string, params?: unknown): Promise<T> {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error("Codex process is not running.");
    }

    const id = this.nextId++;

    return new Promise<T>((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pendingRequests.delete(id);
        reject(new Error(`Request timed out: ${method}`));
      }, REQUEST_TIMEOUT_MS);

      this.pendingRequests.set(id, {
        resolve: resolve as (value: unknown) => void,
        reject,
        timeout,
      });

      try {
        this.writeMessage({ method, id, params });
      } catch (error) {
        clearTimeout(timeout);
        this.pendingRequests.delete(id);
        reject(toError(error));
      }
    });
  }

  sendNotification(method: string, params?: unknown): void {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error("Codex process is not running.");
    }
    this.writeMessage({ method, params });
  }

  private writeMessage(message: Record<string, unknown>): void {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error("Codex stdin is not writable.");
    }
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  private async handleLine(line: string): Promise<void> {
    const trimmed = line.trim();
    if (trimmed.length === 0) {
      return;
    }

    let payload: unknown;
    try {
      payload = JSON.parse(trimmed);
    } catch {
      this.emit("log", `Non-JSON output: ${trimmed}`);
      return;
    }

    if (!isRecord(payload)) {
      return;
    }

    const hasId = "id" in payload;
    const hasMethod = typeof payload.method === "string";
    const hasResultOrError = "result" in payload || "error" in payload;

    if (hasId && hasResultOrError) {
      const response = payload as unknown as JsonRpcResponse;
      const request = this.pendingRequests.get(response.id);
      if (!request) {
        return;
      }
      clearTimeout(request.timeout);
      this.pendingRequests.delete(response.id);

      if (response.error) {
        request.reject(new Error(response.error.message));
      } else {
        request.resolve(response.result);
      }
      return;
    }

    if (hasId && hasMethod) {
      const requestPayload = payload as unknown as JsonRpcRequest;
      await this.handleServerRequest(requestPayload);
      return;
    }

    if (!hasId && hasMethod) {
      this.emit("notification", payload.method, payload.params ?? {});
    }
  }

  private async handleServerRequest(request: JsonRpcRequest): Promise<void> {
    const fallbackDecision = request.method.includes("requestApproval")
      ? ({ decision: "decline" } as ApprovalResponse)
      : null;

    try {
      if (!this.serverRequestHandler) {
        this.writeMessage({ id: request.id, result: fallbackDecision });
        return;
      }

      const result = await this.serverRequestHandler(request);
      this.writeMessage({ id: request.id, result: result ?? fallbackDecision });
    } catch (error) {
      this.writeMessage({
        id: request.id,
        error: {
          code: -32000,
          message: toError(error).message,
        },
      });
    }
  }

  private handleClose(code: number | null, signal: NodeJS.Signals | null): void {
    const wasConnected = this.connected;

    this.connected = false;
    this.rejectPendingRequests(new Error("Codex process stopped."));

    if (this.rl) {
      this.rl.removeAllListeners();
      this.rl.close();
      this.rl = null;
    }

    this.child = null;

    if (wasConnected) {
      this.emit("disconnected", { code, signal });
    }

    this.emit("process-exit", { code, signal });

    if (!this.intentionalStop) {
      this.scheduleRestart();
    }
  }

  private scheduleRestart(): void {
    if (!this.lastStartConfig || this.restartTimer) {
      return;
    }

    const delay = Math.min(10_000, 1_000 * 2 ** this.restartAttempts);
    this.restartAttempts += 1;

    this.emit("log", `Codex app-server disconnected. Reconnecting in ${delay / 1000}s...`);

    this.restartTimer = setTimeout(() => {
      this.restartTimer = null;
      const config = this.lastStartConfig;
      if (!config || this.intentionalStop) {
        return;
      }
      void this.start(config.codexPath, config.cwd, config.logLevel).catch((error: unknown) => {
        this.emit("error", toError(error));
        if (!this.intentionalStop) {
          this.scheduleRestart();
        }
      });
    }, delay);
  }

  private cleanupChild(waitForClose: boolean): void {
    this.connected = false;
    this.rejectPendingRequests(new Error("Codex process stopped."));

    if (this.rl) {
      this.rl.removeAllListeners();
      this.rl.close();
      this.rl = null;
    }

    if (!this.child) {
      return;
    }

    const currentChild = this.child;
    this.child = null;

    if (!currentChild.killed) {
      currentChild.kill("SIGTERM");
      if (!waitForClose) {
        setTimeout(() => {
          if (!currentChild.killed) {
            currentChild.kill("SIGKILL");
          }
        }, 1_500);
      }
    }
  }

  private rejectPendingRequests(error: Error): void {
    for (const pending of this.pendingRequests.values()) {
      clearTimeout(pending.timeout);
      pending.reject(error);
    }
    this.pendingRequests.clear();
  }
}

class CodexSessionService extends EventEmitter {
  private processManager = new CodexProcessManager();
  private readonly sessions = new Map<string, ChatSessionState>();
  private activeThreadId: string | null = null;
  private activeTurnId: string | null = null;

  private pendingTurnContext:
    | {
        referencedPaths: Set<string>;
        allowedMarkdownTargets: Set<string>;
      }
    | null = null;

  private readonly turnContexts = new Map<string, TurnContext>();
  private readonly latestFileChanges = new Map<string, FileChange[]>();
  private readonly pendingApprovals = new Map<
    string,
    {
      approval: PendingFileApproval;
      resolve: (decision: ApprovalResponse) => void;
    }
  >();

  constructor(
    private readonly app: App,
    private readonly settingsProvider: () => CodexPluginSettings,
  ) {
    super();
    this.processManager.setServerRequestHandler((request: JsonRpcRequest) => this.handleServerRequest(request));

    this.processManager.on("connected", () => {
      this.emit("connected");
      void this.refreshSessions();

      if (this.activeThreadId) {
        void this.resumeThread(this.activeThreadId).catch((error: unknown) => {
          this.emit("error", toError(error).message);
        });
      }
    });

    this.processManager.on("disconnected", () => {
      this.activeTurnId = null;
      this.declinePendingApprovals("Session disconnected. Pending file approvals were declined.");
      this.emit("disconnected");
    });

    this.processManager.on("notification", (method: string, params: unknown) => {
      this.handleNotification(method, params);
    });

    this.processManager.on("log", (message: string) => {
      if (this.settingsProvider().logLevel === "debug") {
        this.emit("status", message);
      }
    });

    this.processManager.on("error", (error: Error) => {
      this.emit("error", error.message);
    });
  }

  async connect(): Promise<void> {
    const settings = this.settingsProvider();
    await this.processManager.start(settings.codexPath, this.getVaultRootPath(), settings.logLevel);
  }

  disconnect(): void {
    this.processManager.stop();
  }

  destroy(): void {
    this.disconnect();
    this.removeAllListeners();
  }

  isConnected(): boolean {
    return this.processManager.isConnected();
  }

  getSessions(): ChatSessionState[] {
    return Array.from(this.sessions.values()).sort((a, b) => b.updatedAt - a.updatedAt);
  }

  getActiveThreadId(): string | null {
    return this.activeThreadId;
  }

  async refreshSessions(): Promise<void> {
    await this.ensureConnected();

    try {
      const response = await this.processManager.sendRequest<{ data?: unknown[] }>("thread/list", {
        limit: 100,
        sortKey: "updated_at",
        archived: false,
      });

      const data = Array.isArray(response?.data) ? response.data : [];
      this.sessions.clear();

      for (const entry of data) {
        if (!isRecord(entry)) {
          continue;
        }
        const threadId = toStringSafe(entry.id);
        if (!threadId) {
          continue;
        }

        const title =
          toStringSafe(entry.name) || toStringSafe(entry.preview) || `Thread ${threadId.slice(0, 8)}`;
        const createdAt = toNumberSafe(entry.createdAt) ?? Date.now();
        const updatedAt = toNumberSafe(entry.updatedAt) ?? createdAt;
        const statusType = isRecord(entry.status) ? toStringSafe(entry.status.type) : undefined;

        this.sessions.set(threadId, {
          threadId,
          title,
          status: statusType ?? "idle",
          createdAt,
          updatedAt,
        });
      }

      this.emit("sessions-updated", this.getSessions());
    } catch (error) {
      this.emit("error", `Failed to refresh sessions: ${toError(error).message}`);
    }
  }

  async startNewThread(): Promise<string> {
    await this.ensureConnected();

    const settings = this.settingsProvider();
    const vaultRoot = this.getVaultRootPath();

    let response: unknown;
    try {
      response = await this.processManager.sendRequest("thread/start", {
        model: settings.model,
        cwd: vaultRoot,
        approvalPolicy: settings.approvalMode,
        sandbox: "workspaceWrite",
      });
    } catch {
      response = await this.processManager.sendRequest("thread/start", {
        model: settings.model,
        cwd: vaultRoot,
      });
    }

    const threadId = extractThreadId(response);
    if (!threadId) {
      throw new Error("Codex thread/start response did not include thread id.");
    }

    this.activeThreadId = threadId;
    this.activeTurnId = null;

    this.upsertSession({
      threadId,
      title: `Thread ${threadId.slice(0, 8)}`,
      status: "idle",
      createdAt: Date.now(),
      updatedAt: Date.now(),
    });

    this.emit("active-thread-changed", threadId);
    this.emit("status", `Started thread ${threadId.slice(0, 8)}.`);
    return threadId;
  }

  async resumeThread(threadId: string): Promise<void> {
    await this.ensureConnected();

    const response = await this.processManager.sendRequest("thread/resume", {
      threadId,
    });

    const resolvedThreadId = extractThreadId(response) ?? threadId;
    this.activeThreadId = resolvedThreadId;
    this.activeTurnId = null;

    const existing = this.sessions.get(resolvedThreadId);
    if (existing) {
      existing.updatedAt = Date.now();
      existing.status = "idle";
      this.sessions.set(resolvedThreadId, existing);
    } else {
      this.upsertSession({
        threadId: resolvedThreadId,
        title: `Thread ${resolvedThreadId.slice(0, 8)}`,
        status: "idle",
        createdAt: Date.now(),
        updatedAt: Date.now(),
      });
    }

    this.emit("active-thread-changed", resolvedThreadId);
    this.emit("sessions-updated", this.getSessions());
    this.emit("status", `Resumed thread ${resolvedThreadId.slice(0, 8)}.`);
  }

  async interruptActiveTurn(): Promise<void> {
    await this.ensureConnected();

    if (!this.activeThreadId || !this.activeTurnId) {
      return;
    }

    await this.processManager.sendRequest("turn/interrupt", {
      threadId: this.activeThreadId,
      turnId: this.activeTurnId,
    });

    this.emit("status", "Sent interrupt signal.");
  }

  async startTurn(prompt: string): Promise<string> {
    await this.ensureConnected();

    if (!this.activeThreadId) {
      await this.startNewThread();
    }

    if (!this.activeThreadId) {
      throw new Error("No active thread is available.");
    }

    const context = this.buildTurnContext(prompt);
    this.pendingTurnContext = context;

    const settings = this.settingsProvider();
    const vaultRoot = this.getVaultRootPath();

    const referenceList = Array.from(context.allowedMarkdownTargets);
    const contextHint =
      referenceList.length > 0
        ? `\n\nReferenced markdown paths for this turn:\n${referenceList.map((entry) => `- ${entry}`).join("\n")}`
        : "";

    const response = await this.processManager.sendRequest<{ turn?: unknown }>("turn/start", {
      threadId: this.activeThreadId,
      input: [
        {
          type: "text",
          text: `${prompt}${contextHint}`,
        },
      ],
      cwd: vaultRoot,
      model: settings.model,
      effort: settings.reasoningEffort,
      approvalPolicy: settings.approvalMode,
      sandboxPolicy: {
        type: "workspaceWrite",
        writableRoots: [vaultRoot],
        networkAccess: true,
      },
    });

    const turnId = extractTurnId(response);
    if (!turnId) {
      throw new Error("turn/start succeeded but did not return turn id.");
    }

    this.activeTurnId = turnId;
    this.turnContexts.set(turnId, {
      turnId,
      referencedPaths: new Set(context.referencedPaths),
      allowedMarkdownTargets: new Set(context.allowedMarkdownTargets),
      pendingApprovalIds: new Set(),
    });
    this.pendingTurnContext = null;

    const activeSession = this.sessions.get(this.activeThreadId);
    if (activeSession) {
      activeSession.updatedAt = Date.now();
      activeSession.status = "active";
      this.sessions.set(this.activeThreadId, activeSession);
      this.emit("sessions-updated", this.getSessions());
    }

    this.emit("turn-started", turnId);
    return turnId;
  }

  respondToFileApproval(requestId: string, decision: ApprovalDecision): boolean {
    const pending = this.pendingApprovals.get(requestId);
    if (!pending) {
      return false;
    }

    this.pendingApprovals.delete(requestId);

    if (pending.approval.turnId) {
      const context = this.turnContexts.get(pending.approval.turnId);
      context?.pendingApprovalIds.delete(requestId);
    }

    pending.resolve({ decision });
    this.emit("status", `Responded to file approval: ${decision}.`);
    return true;
  }

  private async ensureConnected(): Promise<void> {
    if (!this.processManager.isConnected()) {
      await this.connect();
    }
  }

  private buildTurnContext(prompt: string): {
    referencedPaths: Set<string>;
    allowedMarkdownTargets: Set<string>;
  } {
    const referencedPaths = this.collectReferencedMarkdownPaths(prompt);

    if (this.settingsProvider().includeActiveNoteByDefault) {
      const activeFile = this.app.workspace.getActiveFile();
      if (activeFile instanceof TFile && activeFile.extension.toLowerCase() === "md") {
        referencedPaths.add(normalizeVaultPath(activeFile.path));
      }
    }

    return {
      referencedPaths,
      allowedMarkdownTargets: new Set(referencedPaths),
    };
  }

  private collectReferencedMarkdownPaths(prompt: string): Set<string> {
    const results = new Set<string>();

    const activePath = this.app.workspace.getActiveFile()?.path;

    const atPattern = /@([^\s]+\.md)\b/g;
    let atMatch: RegExpExecArray | null;
    while ((atMatch = atPattern.exec(prompt)) !== null) {
      const candidate = atMatch[1].replace(/[.,;:!?)]$/, "");
      const resolved = this.resolveFileReference(candidate, activePath);
      if (resolved) {
        results.add(resolved);
      }
    }

    const wikiPattern = /\[\[([^\]]+)\]\]/g;
    let wikiMatch: RegExpExecArray | null;
    while ((wikiMatch = wikiPattern.exec(prompt)) !== null) {
      const raw = wikiMatch[1].trim();
      if (!raw) {
        continue;
      }

      const withoutAlias = raw.split("|")[0].trim();
      const withoutHeading = withoutAlias.split("#")[0].trim();
      if (!withoutHeading) {
        continue;
      }

      const linkedFile = this.app.metadataCache.getFirstLinkpathDest(withoutHeading, activePath ?? "");
      if (linkedFile instanceof TFile && linkedFile.extension.toLowerCase() === "md") {
        results.add(normalizeVaultPath(linkedFile.path));
      }
    }

    return results;
  }

  private resolveFileReference(reference: string, activePath?: string): string | null {
    const normalized = normalizeVaultPath(reference.replace(/^\/+/, ""));

    const direct = this.app.vault.getAbstractFileByPath(normalized);
    if (direct instanceof TFile && direct.extension.toLowerCase() === "md") {
      return normalizeVaultPath(direct.path);
    }

    const relativeCandidate = this.app.metadataCache.getFirstLinkpathDest(normalized, activePath ?? "");
    if (relativeCandidate instanceof TFile && relativeCandidate.extension.toLowerCase() === "md") {
      return normalizeVaultPath(relativeCandidate.path);
    }

    return null;
  }

  private async handleServerRequest(request: JsonRpcRequest): Promise<unknown> {
    if (request.method === "item/fileChange/requestApproval") {
      return this.handleFileChangeApprovalRequest(request);
    }

    if (request.method === "item/commandExecution/requestApproval") {
      this.emit("status", "Declined command execution approval request.");
      return { decision: "decline" } as ApprovalResponse;
    }

    if (request.method === "item/tool/requestUserInput") {
      this.emit("status", "Tool requested user input. Automatically cancelled.");
      return { answers: {} };
    }

    if (request.method.includes("requestApproval")) {
      return { decision: "decline" } as ApprovalResponse;
    }

    return null;
  }

  private async handleFileChangeApprovalRequest(request: JsonRpcRequest): Promise<ApprovalResponse> {
    const params = isRecord(request.params) ? request.params : {};
    const itemId = toStringSafe(params.itemId) ?? "";
    const turnId = toStringSafe(params.turnId);
    const reason = toStringSafe(params.reason) ?? "Codex requested file changes.";
    const requestId = String(request.id);

    let candidateChanges = this.latestFileChanges.get(itemId) ?? extractFileChanges(params.changes);
    if (candidateChanges.length === 0) {
      this.emit("error", "No file changes were provided for approval. Declining request.");
      return { decision: "decline" };
    }

    const evaluation = this.evaluateFileChanges(candidateChanges, turnId ?? undefined);
    candidateChanges = evaluation.normalizedChanges;

    if (!evaluation.allowed) {
      this.emit("status", `Declined file changes automatically: ${evaluation.reason}`);
      return { decision: "decline" };
    }

    const approval: PendingFileApproval = {
      requestId,
      itemId,
      turnId: turnId ?? undefined,
      changes: candidateChanges,
      reason,
      createdAt: Date.now(),
    };

    const turnContext = turnId ? this.turnContexts.get(turnId) : undefined;
    if (turnContext) {
      turnContext.pendingApprovalIds.add(requestId);
    }

    return new Promise<ApprovalResponse>((resolve) => {
      this.pendingApprovals.set(requestId, {
        approval,
        resolve,
      });

      this.emit("file-approval-requested", approval);
    });
  }

  private evaluateFileChanges(
    changes: FileChange[],
    turnId?: string,
  ): { allowed: boolean; reason: string; normalizedChanges: FileChange[] } {
    const settings = this.settingsProvider();
    const context = turnId ? this.turnContexts.get(turnId) : undefined;
    const normalizedChanges: FileChange[] = [];

    for (const change of changes) {
      const normalizedPath = this.toVaultRelativeMarkdownPath(change.path);
      if (!normalizedPath) {
        return {
          allowed: false,
          reason: `Path is outside vault: ${change.path}`,
          normalizedChanges,
        };
      }

      if (!normalizedPath.toLowerCase().endsWith(".md")) {
        return {
          allowed: false,
          reason: `Non-markdown file update blocked: ${normalizedPath}`,
          normalizedChanges,
        };
      }

      if (
        !settings.allowNonReferencedMarkdownEdits &&
        (!context || !context.allowedMarkdownTargets.has(normalizedPath))
      ) {
        return {
          allowed: false,
          reason: `Unreferenced markdown edit blocked: ${normalizedPath}`,
          normalizedChanges,
        };
      }

      normalizedChanges.push({
        path: normalizedPath,
        kind: change.kind,
        diff: change.diff,
      });
    }

    return {
      allowed: true,
      reason: "Allowed",
      normalizedChanges,
    };
  }

  private toVaultRelativeMarkdownPath(candidatePath: string): string | null {
    const cleaned = candidatePath.trim();
    if (!cleaned) {
      return null;
    }

    const vaultRoot = this.getVaultRootPath();

    if (path.isAbsolute(cleaned)) {
      const relative = path.relative(vaultRoot, cleaned);
      if (!relative || relative.startsWith("..") || path.isAbsolute(relative)) {
        return null;
      }
      return normalizeVaultPath(relative);
    }

    const normalized = normalizeVaultPath(cleaned);
    if (normalized.startsWith("../") || normalized.startsWith("/")) {
      return null;
    }
    return normalized;
  }

  private handleNotification(method: string, params: unknown): void {
    switch (method) {
      case "turn/started":
        this.handleTurnStarted(params);
        return;
      case "turn/completed":
        this.handleTurnCompleted(params);
        return;
      case "item/started":
        this.handleItemStarted(params);
        return;
      case "item/completed":
        this.handleItemCompleted(params);
        return;
      case "item/agentMessage/delta":
        this.handleAgentDelta(params);
        return;
      case "item/commandExecution/outputDelta":
        this.handleCommandOutputDelta(params);
        return;
      case "thread/status/changed":
        this.handleThreadStatusChanged(params);
        return;
      case "error":
        this.handleErrorNotification(params);
        return;
      default:
        return;
    }
  }

  private handleTurnStarted(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const turnRecord = isRecord(record.turn) ? record.turn : record;
    const turnId = toStringSafe(turnRecord.id) ?? toStringSafe(record.turnId);

    if (!turnId) {
      return;
    }

    this.activeTurnId = turnId;

    if (!this.turnContexts.has(turnId) && this.pendingTurnContext) {
      this.turnContexts.set(turnId, {
        turnId,
        referencedPaths: new Set(this.pendingTurnContext.referencedPaths),
        allowedMarkdownTargets: new Set(this.pendingTurnContext.allowedMarkdownTargets),
        pendingApprovalIds: new Set(),
      });
      this.pendingTurnContext = null;
    }

    this.emit("turn-started", turnId);
  }

  private handleTurnCompleted(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const turnRecord = isRecord(record.turn) ? record.turn : record;

    const turnId = toStringSafe(turnRecord.id) ?? toStringSafe(record.turnId) ?? this.activeTurnId;
    const status = toStringSafe(turnRecord.status) ?? "completed";

    if (turnId && this.activeTurnId === turnId) {
      this.activeTurnId = null;
    }

    if (turnId) {
      const context = this.turnContexts.get(turnId);
      if (context && context.pendingApprovalIds.size === 0) {
        this.turnContexts.delete(turnId);
      }
    }

    this.emit("turn-completed", {
      turnId,
      status,
      error: extractErrorMessage(turnRecord.error),
    });
  }

  private handleItemStarted(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const item = isRecord(record.item) ? record.item : null;
    if (!item) {
      return;
    }

    const itemType = toStringSafe(item.type);
    const itemId = toStringSafe(item.id);

    if (itemType === "fileChange" && itemId) {
      const changes = extractFileChanges(item.changes);
      this.latestFileChanges.set(itemId, changes);
    }

    if (itemType === "agentMessage") {
      this.emit("agent-message-started", {
        itemId: itemId ?? "",
      });
    }
  }

  private handleItemCompleted(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const item = isRecord(record.item) ? record.item : null;
    if (!item) {
      return;
    }

    const itemType = toStringSafe(item.type);
    const itemId = toStringSafe(item.id);

    if (itemType === "fileChange" && itemId) {
      this.latestFileChanges.delete(itemId);
    }

    if (itemType === "agentMessage") {
      this.emit("agent-message-completed", {
        itemId: itemId ?? "",
      });
    }
  }

  private handleAgentDelta(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const itemId = toStringSafe(record.itemId) ?? toStringSafe(record.id) ?? "";

    const delta =
      toStringSafe(record.delta) ??
      toStringSafe(record.textDelta) ??
      toStringSafe(record.text) ??
      "";

    if (!delta) {
      return;
    }

    this.emit("agent-delta", {
      itemId,
      delta,
    });
  }

  private handleCommandOutputDelta(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const output = toStringSafe(record.delta) ?? toStringSafe(record.output) ?? "";
    if (!output) {
      return;
    }
    this.emit("status", output.trimEnd());
  }

  private handleThreadStatusChanged(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const threadId = toStringSafe(record.threadId);
    const statusRecord = isRecord(record.status) ? record.status : null;
    const status = statusRecord ? toStringSafe(statusRecord.type) : null;

    if (!threadId || !status) {
      return;
    }

    const session = this.sessions.get(threadId);
    if (session) {
      session.status = status;
      session.updatedAt = Date.now();
      this.sessions.set(threadId, session);
      this.emit("sessions-updated", this.getSessions());
    }
  }

  private handleErrorNotification(params: unknown): void {
    const record = isRecord(params) ? params : {};
    const errorRecord = isRecord(record.error) ? record.error : null;
    const message = errorRecord ? toStringSafe(errorRecord.message) : null;

    this.emit("error", message ?? "Codex reported an unknown error.");
  }

  private declinePendingApprovals(reason: string): void {
    for (const [requestId, pending] of this.pendingApprovals.entries()) {
      pending.resolve({ decision: "decline" });
      this.pendingApprovals.delete(requestId);
    }

    if (this.pendingApprovals.size === 0) {
      this.emit("status", reason);
    }
  }

  private upsertSession(session: ChatSessionState): void {
    this.sessions.set(session.threadId, session);
    this.emit("sessions-updated", this.getSessions());
  }

  private getVaultRootPath(): string {
    const adapter = this.app.vault.adapter as { basePath?: string; path?: string };
    const root = adapter.basePath ?? adapter.path;
    if (!root) {
      throw new Error("Could not determine vault root path. Desktop vault is required.");
    }
    return root;
  }
}

class CodexChatView extends ItemView {
  private statusEl!: HTMLDivElement;
  private transcriptEl!: HTMLDivElement;
  private inputEl!: HTMLTextAreaElement;
  private actionButtonEl!: HTMLButtonElement;

  private isSending = false;
  private currentAssistant:
    | {
        itemId: string;
        el: HTMLDivElement;
        text: string;
      }
    | null = null;

  private serviceUnsubscribers: Array<() => void> = [];

  constructor(
    leaf: WorkspaceLeaf,
    private readonly plugin: CodexChatPlugin,
  ) {
    super(leaf);
  }

  getViewType(): string {
    return CODEX_CHAT_VIEW_TYPE;
  }

  getDisplayText(): string {
    return "Codex Chat";
  }

  async onOpen(): Promise<void> {
    const { containerEl } = this;
    containerEl.empty();
    containerEl.addClass("codex-chat-view");

    this.renderStatusRow(containerEl);
    this.renderTranscript(containerEl);
    this.renderComposer(containerEl);
    this.attachServiceListeners();

    this.setConnectionStatus(this.plugin.sessionService.isConnected());
  }

  async onClose(): Promise<void> {
    for (const unsubscribe of this.serviceUnsubscribers) {
      unsubscribe();
    }
    this.serviceUnsubscribers = [];
    this.currentAssistant = null;
  }

  focusInput(): void {
    this.inputEl.focus();
  }

  prefillPrompt(text: string): void {
    this.inputEl.value = text;
    this.focusInput();
  }

  private renderStatusRow(containerEl: HTMLElement): void {
    const statusRowEl = containerEl.createDiv({ cls: "codex-chat-status-row" });

    this.statusEl = statusRowEl.createDiv({ cls: "codex-chat-status" });
    this.statusEl.setText("Disconnected");

    const resetContextButton = statusRowEl.createEl("button", {
      cls: "clickable-icon codex-chat-reset-btn",
      attr: {
        "aria-label": "Reset context",
        title: "Reset context",
      },
    });
    setIcon(resetContextButton, "square-pen");
    if (!resetContextButton.querySelector("svg")) {
      setIcon(resetContextButton, "pencil");
    }
    resetContextButton.addEventListener("click", () => {
      void this.resetContext();
    });
  }

  private renderTranscript(containerEl: HTMLElement): void {
    this.transcriptEl = containerEl.createDiv({ cls: "codex-chat-transcript" });
  }

  private renderComposer(containerEl: HTMLElement): void {
    const composerShell = containerEl.createDiv({ cls: "codex-chat-composer-shell" });
    const composerEl = composerShell.createDiv({ cls: "codex-chat-composer" });

    this.inputEl = composerEl.createEl("textarea", {
      cls: "codex-chat-input",
      attr: {
        placeholder: "Ask Codex... (Ctrl/Cmd+Enter to send)",
      },
    });

    this.inputEl.addEventListener("keydown", (event: KeyboardEvent) => {
      if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
        event.preventDefault();
        void this.sendPrompt();
      }
    });

    const composerActions = composerEl.createDiv({ cls: "codex-chat-composer-actions" });

    this.actionButtonEl = composerActions.createEl("button", {
      cls: "clickable-icon codex-chat-action-btn",
      attr: {
        "aria-label": "Send",
        title: "Send",
      },
    });
    this.actionButtonEl.addEventListener("click", () => {
      void this.handleActionButton();
    });
    this.updateActionButton();

    composerShell.createDiv({
      cls: "codex-chat-hint codex-chat-small",
      text: "Ctrl/Cmd+Enter to send • Enter for new line",
    });
  }

  private attachServiceListeners(): void {
    this.bindServiceEvent("connected", () => {
      this.setConnectionStatus(true);
    });

    this.bindServiceEvent("disconnected", () => {
      this.setConnectionStatus(false);
      this.setBusy(false);
    });

    this.bindServiceEvent("error", (message: string) => {
      this.appendSystemMessage(`Error: ${message}`);
      this.setBusy(false);
    });

    this.bindServiceEvent("turn-started", () => {
      this.setBusy(true);
    });

    this.bindServiceEvent(
      "turn-completed",
      (payload: { turnId?: string; status: string; error?: string }) => {
        this.setBusy(false);
        if (payload.error) {
          this.appendSystemMessage(`Turn failed (${payload.status}): ${payload.error}`);
        }
      },
    );

    this.bindServiceEvent("agent-message-started", (payload: { itemId: string }) => {
      this.ensureCurrentAssistant(payload.itemId);
    });

    this.bindServiceEvent("agent-delta", (payload: { itemId: string; delta: string }) => {
      const assistant = this.ensureCurrentAssistant(payload.itemId);
      assistant.text += payload.delta;
      assistant.el.setText(assistant.text);
      this.scrollTranscriptToBottom();
    });

    this.bindServiceEvent("agent-message-completed", () => {
      this.currentAssistant = null;
      this.scrollTranscriptToBottom();
    });

    this.bindServiceEvent("file-approval-requested", (approval: PendingFileApproval) => {
      this.renderApprovalCard(approval);
      this.setBusy(false);
    });
  }

  private bindServiceEvent(eventName: string, handler: (...args: unknown[]) => void): void {
    this.plugin.sessionService.on(eventName, handler);
    this.serviceUnsubscribers.push(() => {
      this.plugin.sessionService.off(eventName, handler);
    });
  }

  private ensureCurrentAssistant(itemId: string): { itemId: string; el: HTMLDivElement; text: string } {
    if (this.currentAssistant && this.currentAssistant.itemId === itemId) {
      return this.currentAssistant;
    }

    const el = this.appendMessage("assistant", "");
    this.currentAssistant = {
      itemId,
      el,
      text: "",
    };
    return this.currentAssistant;
  }

  private appendMessage(role: "user" | "assistant" | "system", text: string): HTMLDivElement {
    const classes = ["codex-chat-message"];
    if (role === "user") {
      classes.push("codex-chat-message-user");
    } else if (role === "assistant") {
      classes.push("codex-chat-message-assistant");
    } else {
      classes.push("codex-chat-message-system");
    }

    const messageEl = this.transcriptEl.createDiv({ cls: classes.join(" ") });
    messageEl.setText(text);
    this.scrollTranscriptToBottom();
    return messageEl;
  }

  private appendSystemMessage(text: string): void {
    this.appendMessage("system", text);
  }

  private renderApprovalCard(approval: PendingFileApproval): void {
    const card = this.transcriptEl.createDiv({ cls: "codex-chat-approval" });
    card.createDiv({ cls: "codex-chat-approval-title", text: "Approve Markdown Changes" });

    const meta = card.createDiv({ cls: "codex-chat-small" });
    meta.setText(approval.reason || "Codex proposes changes.");

    for (const change of approval.changes) {
      const fileLabel = card.createDiv({ cls: "codex-chat-small" });
      fileLabel.setText(`${change.kind || "modify"}: ${change.path}`);

      const diff = card.createDiv({ cls: "codex-chat-approval-diff" });
      diff.setText(change.diff || "(No diff provided)");
    }

    const actions = card.createDiv({ cls: "codex-chat-approval-actions" });
    const approveButton = actions.createEl("button", { text: "Approve" });
    const declineButton = actions.createEl("button", { text: "Decline" });

    const finish = (decision: ApprovalDecision): void => {
      approveButton.disabled = true;
      declineButton.disabled = true;
      const ok = this.plugin.sessionService.respondToFileApproval(approval.requestId, decision);
      if (!ok) {
        this.appendSystemMessage(`Approval request ${approval.requestId} is no longer active.`);
        return;
      }
      this.appendSystemMessage(
        decision === "accept"
          ? `Approved file changes for request ${approval.requestId}.`
          : `Declined file changes for request ${approval.requestId}.`,
      );
    };

    approveButton.addEventListener("click", () => finish("accept"));
    declineButton.addEventListener("click", () => finish("decline"));

    this.scrollTranscriptToBottom();
  }

  private setConnectionStatus(connected: boolean): void {
    this.statusEl.setText(connected ? "● Connected" : "● Disconnected");
    this.statusEl.classList.toggle("is-connected", connected);
    this.statusEl.classList.toggle("is-disconnected", !connected);
  }

  private setBusy(busy: boolean): void {
    this.isSending = busy;
    this.updateActionButton();
  }

  private updateActionButton(): void {
    if (this.isSending) {
      setIcon(this.actionButtonEl, "square");
      if (!this.actionButtonEl.querySelector("svg")) {
        this.actionButtonEl.setText("■");
      }
      this.actionButtonEl.classList.add("is-stop");
      this.actionButtonEl.setAttribute("aria-label", "Stop");
      this.actionButtonEl.setAttribute("title", "Stop");
      return;
    }

    setIcon(this.actionButtonEl, "arrow-up");
    if (!this.actionButtonEl.querySelector("svg")) {
      setIcon(this.actionButtonEl, "send");
    }
    if (!this.actionButtonEl.querySelector("svg")) {
      this.actionButtonEl.setText("↑");
    }
    this.actionButtonEl.classList.remove("is-stop");
    this.actionButtonEl.setAttribute("aria-label", "Send");
    this.actionButtonEl.setAttribute("title", "Send");
  }

  private async handleActionButton(): Promise<void> {
    if (this.isSending) {
      try {
        await this.plugin.sessionService.interruptActiveTurn();
      } catch (error) {
        this.appendSystemMessage(`Failed to interrupt turn: ${toError(error).message}`);
      }
      return;
    }

    await this.sendPrompt();
  }

  private async resetContext(): Promise<void> {
    try {
      if (!this.plugin.sessionService.isConnected()) {
        await this.plugin.sessionService.connect();
      }

      if (this.isSending) {
        try {
          await this.plugin.sessionService.interruptActiveTurn();
        } catch {
          // Best effort: continue creating a new context even if interrupt fails.
        }
      }

      await this.plugin.sessionService.startNewThread();

      this.setBusy(false);
      this.currentAssistant = null;
      this.transcriptEl.empty();
      this.inputEl.value = "";
      this.focusInput();
    } catch (error) {
      this.appendSystemMessage(`Failed to reset context: ${toError(error).message}`);
    }
  }

  private async sendPrompt(): Promise<void> {
    if (this.isSending) {
      return;
    }

    const prompt = this.inputEl.value.trim();
    if (!prompt) {
      return;
    }

    if (!this.plugin.sessionService.isConnected()) {
      try {
        await this.plugin.sessionService.connect();
      } catch (error) {
        this.appendSystemMessage(`Failed to connect to Codex: ${toError(error).message}`);
        return;
      }
    }

    this.appendMessage("user", prompt);
    this.inputEl.value = "";

    try {
      this.setBusy(true);
      await this.plugin.sessionService.startTurn(prompt);
    } catch (error) {
      this.appendSystemMessage(`Failed to send prompt: ${toError(error).message}`);
      this.setBusy(false);
    }
  }

  private scrollTranscriptToBottom(): void {
    this.transcriptEl.scrollTop = this.transcriptEl.scrollHeight;
  }
}

export default class CodexChatPlugin extends Plugin {
  settings: CodexPluginSettings = { ...DEFAULT_SETTINGS };
  state: PluginState = { ...DEFAULT_STATE };
  sessionService!: CodexSessionService;

  private saveDebounceTimer: NodeJS.Timeout | null = null;

  async onload(): Promise<void> {
    await this.loadPluginData();

    this.sessionService = new CodexSessionService(this.app, () => this.settings);

    this.registerView(CODEX_CHAT_VIEW_TYPE, (leaf: WorkspaceLeaf) => new CodexChatView(leaf, this));

    this.addCommand({
      id: "open-codex-chat",
      name: "Open Codex Chat",
      callback: () => {
        void this.activateChatView();
      },
    });

    this.addCommand({
      id: "ask-codex-about-current-note",
      name: "Ask Codex About Current Note",
      callback: () => {
        void this.askAboutCurrentNote();
      },
    });

    this.addCommand({
      id: "new-codex-conversation",
      name: "New Codex Conversation",
      callback: () => {
        void this.sessionService.startNewThread().catch((error: unknown) => {
          new Notice(`Failed to start conversation: ${toError(error).message}`);
        });
      },
    });

    this.addCommand({
      id: "stop-codex-current-turn",
      name: "Stop Current Codex Turn",
      callback: () => {
        void this.sessionService.interruptActiveTurn().catch((error: unknown) => {
          new Notice(`Failed to stop turn: ${toError(error).message}`);
        });
      },
    });

    this.addRibbonIcon("bot", "Open Codex Chat", () => {
      void this.activateChatView();
    });

    this.addSettingTab(new CodexSettingsTab(this.app, this));

    this.bindSessionEvents();

    if (this.settings.autoConnect) {
      void this.initialConnect();
    }
  }

  onunload(): void {
    if (this.saveDebounceTimer) {
      clearTimeout(this.saveDebounceTimer);
      this.saveDebounceTimer = null;
    }

    this.app.workspace.detachLeavesOfType(CODEX_CHAT_VIEW_TYPE);

    if (this.sessionService) {
      this.sessionService.destroy();
    }
  }

  async saveSettings(): Promise<void> {
    await this.persistPluginData();
  }

  async activateChatView(): Promise<CodexChatView | null> {
    const leaves = this.app.workspace.getLeavesOfType(CODEX_CHAT_VIEW_TYPE);
    let leaf: WorkspaceLeaf | null = leaves.length > 0 ? leaves[0] : null;

    if (!leaf) {
      leaf = this.app.workspace.getRightLeaf(false);
      if (!leaf) {
        return null;
      }
      await leaf.setViewState({
        type: CODEX_CHAT_VIEW_TYPE,
        active: true,
      });
    }

    this.app.workspace.revealLeaf(leaf);
    const view = leaf.view;
    if (view instanceof CodexChatView) {
      return view;
    }
    return null;
  }

  private async askAboutCurrentNote(): Promise<void> {
    const active = this.app.workspace.getActiveFile();
    const view = await this.activateChatView();

    if (!view) {
      return;
    }

    if (active instanceof TFile && active.extension.toLowerCase() === "md") {
      view.prefillPrompt(`@${normalizeVaultPath(active.path)} `);
      return;
    }

    view.focusInput();
  }

  private bindSessionEvents(): void {
    this.sessionService.on("sessions-updated", (sessions: ChatSessionState[]) => {
      this.state.sessions = sessions;
      this.schedulePersist();
    });

    this.sessionService.on("active-thread-changed", (threadId: string) => {
      this.state.lastThreadId = threadId;
      this.schedulePersist();
    });

    this.sessionService.on("error", (message: string) => {
      new Notice(`Codex Chat: ${message}`);
    });
  }

  private async initialConnect(): Promise<void> {
    try {
      await this.sessionService.connect();
      await this.sessionService.refreshSessions();

      if (this.state.lastThreadId) {
        await this.sessionService.resumeThread(this.state.lastThreadId);
      }
    } catch (error) {
      new Notice(`Codex Chat could not connect: ${toError(error).message}`);
    }
  }

  private schedulePersist(): void {
    if (this.saveDebounceTimer) {
      clearTimeout(this.saveDebounceTimer);
    }

    this.saveDebounceTimer = setTimeout(() => {
      this.saveDebounceTimer = null;
      void this.persistPluginData();
    }, 300);
  }

  private async loadPluginData(): Promise<void> {
    const persisted = (await this.loadData()) as PersistedPluginData | null;
    const persistedSettings = persisted?.settings ?? {};

    this.settings = {
      ...DEFAULT_SETTINGS,
      ...persistedSettings,
      approvalMode: normalizeApprovalMode(persistedSettings.approvalMode),
    };

    this.state = {
      ...DEFAULT_STATE,
      ...(persisted?.state ?? {}),
      sessions: Array.isArray(persisted?.state?.sessions)
        ? (persisted?.state?.sessions as ChatSessionState[])
        : [],
      lastThreadId: persisted?.state?.lastThreadId ?? null,
    };
  }

  private async persistPluginData(): Promise<void> {
    await this.saveData({
      settings: this.settings,
      state: this.state,
    } as PersistedPluginData);
  }
}

class CodexSettingsTab extends PluginSettingTab {
  constructor(
    app: App,
    private readonly plugin: CodexChatPlugin,
  ) {
    super(app, plugin);
  }

  display(): void {
    const { containerEl } = this;
    containerEl.empty();

    containerEl.createEl("h2", { text: "Codex Chat Settings" });

    new Setting(containerEl)
      .setName("Codex binary path")
      .setDesc("Path to the local Codex CLI executable.")
      .addText((text) =>
        text
          .setPlaceholder("codex")
          .setValue(this.plugin.settings.codexPath)
          .onChange(async (value: string) => {
            this.plugin.settings.codexPath = value.trim() || "codex";
            await this.plugin.saveSettings();
          }),
      )
      .addButton((button) =>
        button.setButtonText("Test").onClick(async () => {
          const command = `${this.plugin.settings.codexPath} --version`;
          try {
            const result = await execAsync(command);
            new Notice(`Codex detected: ${(result.stdout || result.stderr).trim()}`);
          } catch (error) {
            new Notice(`Failed to run codex --version: ${toError(error).message}`);
          }
        }),
      );

    new Setting(containerEl)
      .setName("Model")
      .setDesc("Default model passed to turn/start and thread/start.")
      .addText((text) =>
        text
          .setPlaceholder("gpt-5.4")
          .setValue(this.plugin.settings.model)
          .onChange(async (value: string) => {
            this.plugin.settings.model = value.trim() || DEFAULT_SETTINGS.model;
            await this.plugin.saveSettings();
          }),
      );

    new Setting(containerEl)
      .setName("Reasoning effort")
      .setDesc("Default Codex reasoning effort.")
      .addDropdown((dropdown) => {
        dropdown
          .addOption("low", "Low")
          .addOption("medium", "Medium")
          .addOption("high", "High")
          .setValue(this.plugin.settings.reasoningEffort)
          .onChange(async (value: string) => {
            if (value === "low" || value === "medium" || value === "high") {
              this.plugin.settings.reasoningEffort = value;
              await this.plugin.saveSettings();
            }
          });
      });

    new Setting(containerEl)
      .setName("Approval mode")
      .setDesc("Default Codex approval mode.")
      .addDropdown((dropdown) => {
        dropdown
          .addOption("on-request", "On Request")
          .addOption("on-failure", "On Failure")
          .addOption("untrusted", "Untrusted")
          .addOption("never", "Never")
          .setValue(this.plugin.settings.approvalMode)
          .onChange(async (value: string) => {
            if (
              value === "on-request" ||
              value === "on-failure" ||
              value === "untrusted" ||
              value === "never"
            ) {
              this.plugin.settings.approvalMode = value;
              await this.plugin.saveSettings();
            }
          });
      });

    new Setting(containerEl)
      .setName("Include active note by default")
      .setDesc("Automatically include active markdown note as an allowed edit target.")
      .addToggle((toggle) =>
        toggle.setValue(this.plugin.settings.includeActiveNoteByDefault).onChange(async (value: boolean) => {
          this.plugin.settings.includeActiveNoteByDefault = value;
          await this.plugin.saveSettings();
        }),
      );

    new Setting(containerEl)
      .setName("Allow non-referenced markdown edits")
      .setDesc("If disabled, only referenced markdown files can be edited by approvals.")
      .addToggle((toggle) =>
        toggle
          .setValue(this.plugin.settings.allowNonReferencedMarkdownEdits)
          .onChange(async (value: boolean) => {
            this.plugin.settings.allowNonReferencedMarkdownEdits = value;
            await this.plugin.saveSettings();
          }),
      );

    new Setting(containerEl)
      .setName("Auto-connect on startup")
      .setDesc("Connect to Codex app-server when plugin loads.")
      .addToggle((toggle) =>
        toggle.setValue(this.plugin.settings.autoConnect).onChange(async (value: boolean) => {
          this.plugin.settings.autoConnect = value;
          await this.plugin.saveSettings();
        }),
      );

    new Setting(containerEl)
      .setName("Log level")
      .setDesc("Set plugin logging verbosity.")
      .addDropdown((dropdown) => {
        dropdown
          .addOption("debug", "Debug")
          .addOption("info", "Info")
          .addOption("warn", "Warn")
          .addOption("error", "Error")
          .setValue(this.plugin.settings.logLevel)
          .onChange(async (value: string) => {
            if (value === "debug" || value === "info" || value === "warn" || value === "error") {
              this.plugin.settings.logLevel = value;
              await this.plugin.saveSettings();
            }
          });
      });

    new Setting(containerEl)
      .setName("Connect now")
      .setDesc("Manually connect to local Codex app-server.")
      .addButton((button) =>
        button.setButtonText("Connect").onClick(async () => {
          try {
            await this.plugin.sessionService.connect();
            await this.plugin.sessionService.refreshSessions();
            new Notice("Connected to Codex app-server.");
          } catch (error) {
            new Notice(`Connection failed: ${toError(error).message}`);
          }
        }),
      );
  }
}

function extractThreadId(response: unknown): string | null {
  const record = isRecord(response) ? response : null;
  const threadRecord = record && isRecord(record.thread) ? record.thread : null;
  return threadRecord ? toStringSafe(threadRecord.id) : null;
}

function extractTurnId(response: unknown): string | null {
  const record = isRecord(response) ? response : null;
  const turnRecord = record && isRecord(record.turn) ? record.turn : null;
  return turnRecord ? toStringSafe(turnRecord.id) : null;
}

function extractErrorMessage(error: unknown): string | undefined {
  if (typeof error === "string") {
    return error;
  }

  if (isRecord(error)) {
    const message = toStringSafe(error.message);
    if (message) {
      return message;
    }
  }

  return undefined;
}

function extractFileChanges(raw: unknown): FileChange[] {
  if (!Array.isArray(raw)) {
    return [];
  }

  const changes: FileChange[] = [];
  for (const entry of raw) {
    if (!isRecord(entry)) {
      continue;
    }

    const rawPath = toStringSafe(entry.path);
    if (!rawPath) {
      continue;
    }

    changes.push({
      path: rawPath,
      kind: toStringSafe(entry.kind) ?? "modify",
      diff: toStringSafe(entry.diff) ?? "",
    });
  }

  return changes;
}

function normalizeVaultPath(input: string): string {
  return path.posix
    .normalize(input.replace(/\\/g, "/"))
    .replace(/^\.\//, "")
    .replace(/^\/+/, "");
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function toStringSafe(value: unknown): string | null {
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  return null;
}

function toNumberSafe(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return null;
}

function toError(error: unknown): Error {
  if (error instanceof Error) {
    return error;
  }
  return new Error(typeof error === "string" ? error : "Unknown error");
}

function normalizeApprovalMode(value: unknown): ApprovalMode {
  if (typeof value !== "string") {
    return DEFAULT_SETTINGS.approvalMode;
  }

  const normalized = value.trim();

  switch (normalized) {
    case "untrusted":
    case "on-failure":
    case "on-request":
    case "never":
      return normalized;
    case "onRequest":
      return "on-request";
    case "onFailure":
      return "on-failure";
    case "unlessTrusted":
      return "untrusted";
    default:
      return DEFAULT_SETTINGS.approvalMode;
  }
}
