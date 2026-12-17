import type { VoiceInfo } from "@/client/types.gen";

const SARVAM_LANG_NAMES: Record<string, [string, string]> = {
    as: ["Assamese", "as"],
    bn: ["Bengali", "bn"],
    en: ["English", "en"],
    enhi: ["English-Hindi", "en-hi"],
    gu: ["Gujarati", "gu"],
    hi: ["Hindi", "hi"],
    kn: ["Kannada", "kn"],
    mr: ["Marathi", "mr"],
    pa: ["Punjabi", "pa"],
    ta: ["Tamil", "ta"],
    te: ["Telugu", "te"],
};

function capitalize(value: string): string {
    return value.charAt(0).toUpperCase() + value.slice(1);
}

function sarvamStyleName(styleKey: string): string {
    if (styleKey.toLowerCase() === "kyc") return "KYC";
    return styleKey.replaceAll("_", " ").split(" ").map(capitalize).join(" ");
}

const RUMIK_STATIC_VOICES: Record<string, { gender: string; description: string }> = {
    emma: { gender: "Female", description: "Named speaker (emma)" },
    mia: { gender: "Female", description: "Named speaker (mia)" },
    sophia: { gender: "Female", description: "Named speaker (sophia)" },
    ava: { gender: "Female", description: "Named speaker (ava)" },
    ira: { gender: "Female", description: "Named speaker (ira)" },
    siya: { gender: "Female", description: "Named speaker (siya)" },
    aisha: { gender: "Female", description: "Named speaker (aisha)" },
    zoya: { gender: "Female", description: "Named speaker (zoya)" },
    lucas: { gender: "Male", description: "Named speaker (lucas)" },
    noah: { gender: "Male", description: "Named speaker (noah)" },
    theo: { gender: "Male", description: "Named speaker (theo)" },
    adam: { gender: "Male", description: "Named speaker (adam)" },
    custom: { gender: "Unspecified", description: "Uses the natural-language description field to steer" },
};

/**
 * For providers with a static voice list (like Sarvam Bulbul or Rumik Mulberry),
 * parse the schema options directly on the client to provide 0 ms instant loading,
 * rich metadata, and search without unnecessary network calls.
 */
export function getStaticVoices(provider: string, options?: string[], model?: string): VoiceInfo[] | undefined {
    if (provider === "rumik" && options?.length) {
        return options.map((voiceId) => {
            const meta = RUMIK_STATIC_VOICES[voiceId];
            if (meta) {
                return {
                    voice_id: voiceId,
                    name: voiceId === "custom" ? "Mulberry - Custom Voice" : `Mulberry - ${capitalize(voiceId)}`,
                    gender: meta.gender,
                    description: meta.description,
                };
            }
            return {
                voice_id: voiceId,
                name: capitalize(voiceId),
                description: voiceId,
            };
        });
    }

    if (provider !== "sarvam" || !options?.length) return undefined;

    if (model === "bulbul:v3") {
        return options.map((name) => ({
            voice_id: name,
            name: capitalize(name),
            description: "Multilingual",
            language: "multilingual",
        }));
    }

    return options.map((voiceId) => {
        const parts = voiceId.split("_");
        if (parts.length >= 3) {
            const rawName = parts[0];
            const langCode = parts[1];
            const styleKey = parts.slice(2).join("_");
            const [langName, langTag] = SARVAM_LANG_NAMES[langCode] || [capitalize(langCode), langCode];
            const styleName = sarvamStyleName(styleKey);
            const speakerName = capitalize(rawName);
            return {
                voice_id: voiceId,
                name: speakerName,
                description: `${langName} • ${styleName} • ${voiceId}`,
                accent: styleName,
                language: langTag,
            };
        }
        return {
            voice_id: voiceId,
            name: capitalize(voiceId.replaceAll("_", " ")),
            description: voiceId,
        };
    });
}
