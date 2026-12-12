// 把一家供应商复制到另一个应用：只搬名字、请求地址和 API Key，模型用目标应用的默认值。
//
// 只在「URL + Key」形状的六个应用之间做（Claude Code / Claude Desktop / Codex /
// Gemini CLI / Antigravity / Grok Build）：搬过去能直接用或按需补模型。
// 其余应用（累加式、Pi 一族…）的配置形状各不相同，不在这里转换。
import type { AppId } from "@/lib/api/types";
import type { Provider } from "@/types";
import {
  buildGrokBuildConfig,
  parseGrokBuildConfig,
  GROK_BUILD_DEFAULT_API_BACKEND,
  GROK_BUILD_DEFAULT_CONTEXT_WINDOW,
  GROK_BUILD_DEFAULT_MODEL,
} from "@/utils/grokBuildConfig";
import {
  extractCodexBaseUrl,
  extractCodexExperimentalBearerToken,
} from "@/utils/codexConfigUtils";
import { generateThirdPartyConfig } from "@/config/codexProviderPresets";

/** 能互相复制的应用。顺序就是子菜单里的顺序。 */
export const CROSS_COPY_APPS = [
  "claude",
  "claude-desktop",
  "codex",
  "gemini",
  "agy",
  "grokbuild",
] as const;

export type CrossCopyApp = (typeof CROSS_COPY_APPS)[number];

function isCrossCopyApp(app: AppId): app is CrossCopyApp {
  return (CROSS_COPY_APPS as readonly string[]).includes(app);
}

/** 目标应用没有配模型时的默认模型。 */
const CROSS_COPY_DEFAULT_MODELS = {
  codex: "gpt-5.6-sol",
  gemini: "gemini-3.8-flash",
  grokbuild: GROK_BUILD_DEFAULT_MODEL,
} as const;

interface CopyCredentials {
  baseUrl: string;
  apiKey: string;
}

const text = (value: unknown): string =>
  typeof value === "string" ? value.trim() : "";

const envOf = (config: Record<string, any>) =>
  (config.env && typeof config.env === "object" ? config.env : {}) as Record<
    string,
    unknown
  >;

/** 从任意应用的行里读出「请求地址 + Key」；读不到的部分是空串。 */
export function readCopyCredentials(
  appId: AppId,
  provider: Pick<Provider, "settingsConfig">,
): CopyCredentials {
  const config = (provider.settingsConfig ?? {}) as Record<string, any>;
  const env = envOf(config);
  switch (appId) {
    case "claude":
    case "claude-desktop":
      return {
        baseUrl: text(env.ANTHROPIC_BASE_URL),
        apiKey: text(env.ANTHROPIC_AUTH_TOKEN) || text(env.ANTHROPIC_API_KEY),
      };
    case "codex": {
      const auth = (config.auth ?? {}) as Record<string, unknown>;
      const configText = text(config.config);
      return {
        baseUrl: extractCodexBaseUrl(configText) ?? "",
        // 和 UsageScriptModal 一样：auth 里没有时再看 config.toml 的
        // experimental_bearer_token
        apiKey:
          text(auth.OPENAI_API_KEY) ||
          text(extractCodexExperimentalBearerToken(configText)),
      };
    }
    case "gemini":
    case "agy":
      return {
        baseUrl: text(env.GOOGLE_GEMINI_BASE_URL),
        apiKey: text(env.GEMINI_API_KEY) || text(env.GOOGLE_API_KEY),
      };
    case "grokbuild": {
      const parsed = parseGrokBuildConfig(text(config.config));
      return { baseUrl: parsed.baseUrl, apiKey: parsed.apiKey };
    }
    default:
      return { baseUrl: "", apiKey: "" };
  }
}

/** 去掉末尾斜杠。 */
const trimUrl = (url: string): string => url.trim().replace(/\/+$/, "");

/**
 * Anthropic / Gemini 客户端的 base url 不带版本段（它们自己拼 `/v1/messages`、
 * `/v1beta/...`），从 Codex 那种带 `/v1` 的地址搬过来时要去掉。
 */
export function toRootBaseUrl(url: string): string {
  return trimUrl(trimUrl(url).replace(/\/v1$/i, ""));
}

/**
 * Codex / Grok Build 的 base url 要带版本段：只有纯 origin（或已带 `/v1`）才补，
 * 带自定义前缀的地址原样保留（和 `UniversalProvider::to_codex_provider` 一致）。
 */
export function toVersionedBaseUrl(url: string): string {
  const trimmed = trimUrl(url);
  if (/\/v1$/i.test(trimmed)) return trimmed;
  const rest = trimmed.split("://")[1] ?? trimmed;
  return rest.includes("/") ? trimmed : `${trimmed}/v1`;
}

interface CopySource {
  name: string;
  settingsConfig: Record<string, any>;
  websiteUrl?: string;
  icon?: string;
  iconColor?: string;
}

/**
 * 生成复制到 `target` 应用的供应商行（不含 id / createdAt）。读不到地址或 Key 时返回
 * `null`；源应用不在可复制范围内同样返回 `null`。
 *
 * 只带名字、地址和 Key：模型用目标应用的默认值，分类、用量脚本等元数据都不带
 * （源行的 `official` 分类搬过去会把这张卡标成官方卡）。
 */
export function buildCrossAppProvider(
  target: CrossCopyApp,
  source: CopySource,
  sourceApp: AppId,
): Omit<Provider, "id" | "createdAt"> | null {
  if (!isCrossCopyApp(sourceApp) || sourceApp === target) return null;
  const { baseUrl, apiKey } = readCopyCredentials(sourceApp, source);
  if (!baseUrl || !apiKey) return null;

  const name = source.name;
  const base: Omit<Provider, "id" | "createdAt"> = {
    name,
    websiteUrl: source.websiteUrl,
    icon: source.icon,
    iconColor: source.iconColor,
    settingsConfig: {},
  };
  switch (target) {
    case "claude":
    case "claude-desktop":
      base.settingsConfig = {
        env: {
          ANTHROPIC_BASE_URL: toRootBaseUrl(baseUrl),
          ANTHROPIC_AUTH_TOKEN: apiKey,
        },
      };
      if (target === "claude-desktop") {
        // 直连卡：Desktop 直接拿这组地址和 Key 发请求。
        // 不写模型路由，让它自己发现模型。
        base.meta = { claudeDesktopMode: "direct" };
      }
      return base;
    case "codex":
      base.settingsConfig = {
        auth: { OPENAI_API_KEY: apiKey },
        config: generateThirdPartyConfig(
          name,
          toVersionedBaseUrl(baseUrl),
          CROSS_COPY_DEFAULT_MODELS.codex,
        ),
      };
      return base;
    case "gemini":
      base.settingsConfig = {
        env: {
          GOOGLE_GEMINI_BASE_URL: toRootBaseUrl(baseUrl),
          GEMINI_API_KEY: apiKey,
          GEMINI_MODEL: CROSS_COPY_DEFAULT_MODELS.gemini,
        },
      };
      return base;
    case "agy":
      base.settingsConfig = {
        env: {
          GOOGLE_GEMINI_BASE_URL: toRootBaseUrl(baseUrl),
          GEMINI_API_KEY: apiKey,
        },
      };
      return base;
    case "grokbuild":
      base.settingsConfig = {
        config: buildGrokBuildConfig({
          model: GROK_BUILD_DEFAULT_MODEL,
          upstreamModel: GROK_BUILD_DEFAULT_MODEL,
          baseUrl: toVersionedBaseUrl(baseUrl),
          name,
          apiKey,
          apiBackend: GROK_BUILD_DEFAULT_API_BACKEND,
          contextWindow: GROK_BUILD_DEFAULT_CONTEXT_WINDOW,
        }),
      };
      return base;
  }
}

/** 这张卡能复制到哪些应用：源应用不在范围内、或读不到地址 / Key 时为空。 */
export function crossCopyTargets(
  sourceApp: AppId,
  provider: Pick<Provider, "settingsConfig">,
): CrossCopyApp[] {
  if (!isCrossCopyApp(sourceApp)) return [];
  const { baseUrl, apiKey } = readCopyCredentials(sourceApp, provider);
  if (!baseUrl || !apiKey) return [];
  return CROSS_COPY_APPS.filter((app) => app !== sourceApp);
}
