import { describe, expect, it } from "vitest";
import {
  CROSS_COPY_APPS,
  buildCrossAppProvider,
  crossCopyTargets,
  readCopyCredentials,
  toRootBaseUrl,
  toVersionedBaseUrl,
} from "@/utils/crossAppCopy";
import { parseGrokBuildConfig } from "@/utils/grokBuildConfig";
import { extractCodexBaseUrl } from "@/utils/codexConfigUtils";

const claudeProvider = {
  name: "PackyCode",
  settingsConfig: {
    env: {
      ANTHROPIC_BASE_URL: "https://www.packyapi.ai",
      ANTHROPIC_AUTH_TOKEN: "sk-claude",
    },
  },
};

const codexProvider = {
  name: "PackyCode",
  settingsConfig: {
    auth: { OPENAI_API_KEY: "sk-codex" },
    config: `model_provider = "custom"
model = "gpt-6.1-sol"

[model_providers.custom]
name = "packycode"
base_url = "https://www.packyapi.ai/v1"
wire_api = "responses"
requires_openai_auth = true`,
  },
};

const geminiProvider = {
  name: "CherryIN",
  settingsConfig: {
    env: {
      GOOGLE_GEMINI_BASE_URL: "https://open.cherryin.net",
      GEMINI_API_KEY: "sk-gemini",
      GEMINI_MODEL: "google/gemini-3.8-flash",
    },
  },
};

const grokProvider = {
  name: "APINebula",
  settingsConfig: {
    config: `[models]
default = "grok-4.7"

[model."grok-4.7"]
model = "grok-4.7"
base_url = "https://apinebula.ai/v1"
name = "APINebula"
api_key = "sk-grok"
api_backend = "responses"
context_window = 500000
`,
  },
};

describe("readCopyCredentials", () => {
  it("reads base url and key from every supported app", () => {
    expect(readCopyCredentials("claude", claudeProvider)).toEqual({
      baseUrl: "https://www.packyapi.ai",
      apiKey: "sk-claude",
    });
    expect(readCopyCredentials("codex", codexProvider)).toEqual({
      baseUrl: "https://www.packyapi.ai/v1",
      apiKey: "sk-codex",
    });
    expect(readCopyCredentials("gemini", geminiProvider)).toEqual({
      baseUrl: "https://open.cherryin.net",
      apiKey: "sk-gemini",
    });
    expect(readCopyCredentials("agy", geminiProvider)).toEqual({
      baseUrl: "https://open.cherryin.net",
      apiKey: "sk-gemini",
    });
    expect(readCopyCredentials("grokbuild", grokProvider)).toEqual({
      baseUrl: "https://apinebula.ai/v1",
      apiKey: "sk-grok",
    });
  });

  it("falls back to ANTHROPIC_API_KEY and GOOGLE_API_KEY", () => {
    expect(
      readCopyCredentials("claude", {
        settingsConfig: {
          env: {
            ANTHROPIC_BASE_URL: "https://a.example",
            ANTHROPIC_API_KEY: "sk-api",
          },
        },
      }).apiKey,
    ).toBe("sk-api");
    expect(
      readCopyCredentials("gemini", {
        settingsConfig: {
          env: {
            GOOGLE_GEMINI_BASE_URL: "https://g.example",
            GOOGLE_API_KEY: "g-key",
          },
        },
      }).apiKey,
    ).toBe("g-key");
  });
});

describe("base url normalization", () => {
  it("strips /v1 for the Anthropic and Gemini clients", () => {
    expect(toRootBaseUrl("https://x.example/v1/")).toBe("https://x.example");
    expect(toRootBaseUrl("https://x.example/anthropic")).toBe(
      "https://x.example/anthropic",
    );
  });

  it("adds /v1 only for an origin-only url", () => {
    expect(toVersionedBaseUrl("https://x.example")).toBe(
      "https://x.example/v1",
    );
    expect(toVersionedBaseUrl("https://x.example/v1")).toBe(
      "https://x.example/v1",
    );
    // 自定义前缀不补版本段
    expect(toVersionedBaseUrl("https://x.example/openai")).toBe(
      "https://x.example/openai",
    );
  });
});

describe("crossCopyTargets", () => {
  it("lists the other four apps for a supported source", () => {
    expect(crossCopyTargets("claude", claudeProvider)).toEqual(
      CROSS_COPY_APPS.filter((app) => app !== "claude"),
    );
  });

  it("is empty for apps outside the supported set", () => {
    expect(crossCopyTargets("opencode", claudeProvider)).toEqual([]);
  });

  it("is empty when the row has no key", () => {
    expect(
      crossCopyTargets("claude", {
        settingsConfig: { env: { ANTHROPIC_BASE_URL: "https://a.example" } },
      }),
    ).toEqual([]);
  });
});

describe("buildCrossAppProvider", () => {
  it("copies to Claude with a root base url and bearer token", () => {
    const copied = buildCrossAppProvider("claude", codexProvider, "codex");
    expect(copied?.name).toBe("PackyCode");
    expect(copied?.settingsConfig).toEqual({
      env: {
        ANTHROPIC_BASE_URL: "https://www.packyapi.ai",
        ANTHROPIC_AUTH_TOKEN: "sk-codex",
      },
    });
    expect(copied?.meta).toBeUndefined();
  });

  it("marks the Claude Desktop copy as a direct card", () => {
    const copied = buildCrossAppProvider(
      "claude-desktop",
      claudeProvider,
      "claude",
    );
    expect(copied?.meta).toEqual({ claudeDesktopMode: "direct" });
    expect(copied?.settingsConfig).toEqual(claudeProvider.settingsConfig);
  });

  it("copies to Codex with a versioned url and default model", () => {
    const copied = buildCrossAppProvider("codex", claudeProvider, "claude");
    const config = copied?.settingsConfig as { auth: unknown; config: string };
    expect(config.auth).toEqual({ OPENAI_API_KEY: "sk-claude" });
    expect(extractCodexBaseUrl(config.config)).toBe(
      "https://www.packyapi.ai/v1",
    );
    expect(config.config).toContain('model = "gpt-5.6-sol"');
  });

  it("copies to Gemini with the default model", () => {
    const copied = buildCrossAppProvider("gemini", codexProvider, "codex");
    expect(copied?.settingsConfig).toEqual({
      env: {
        GOOGLE_GEMINI_BASE_URL: "https://www.packyapi.ai",
        GEMINI_API_KEY: "sk-codex",
        GEMINI_MODEL: "gemini-3.8-flash",
      },
    });
  });

  it("copies to Antigravity with base url and api key only", () => {
    const copied = buildCrossAppProvider("agy", codexProvider, "codex");
    expect(copied?.settingsConfig).toEqual({
      env: {
        GOOGLE_GEMINI_BASE_URL: "https://www.packyapi.ai",
        GEMINI_API_KEY: "sk-codex",
      },
    });
  });

  it("copies to Grok Build with a valid model table", () => {
    const copied = buildCrossAppProvider("grokbuild", claudeProvider, "claude");
    const parsed = parseGrokBuildConfig(
      (copied?.settingsConfig as { config: string }).config,
    );
    expect(parsed.baseUrl).toBe("https://www.packyapi.ai/v1");
    expect(parsed.apiKey).toBe("sk-claude");
    expect(parsed.name).toBe("PackyCode");
    expect(parsed.model).toBe("grok-4.7");
  });

  it("does not copy a row onto its own app", () => {
    expect(
      buildCrossAppProvider("claude", claudeProvider, "claude"),
    ).toBeNull();
  });

  it("refuses a source outside the supported set", () => {
    expect(
      buildCrossAppProvider("claude", claudeProvider, "opencode"),
    ).toBeNull();
  });

  it("refuses a row without credentials", () => {
    expect(
      buildCrossAppProvider(
        "claude",
        { name: "x", settingsConfig: { auth: { OPENAI_API_KEY: "sk" } } },
        "codex",
      ),
    ).toBeNull();
  });
});
