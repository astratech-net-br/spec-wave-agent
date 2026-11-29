//! Uso de LLM de uma execução, para o relatório de custos do spec-wave.
//!
//! Na fonte `api` o agente reporta, junto do desfecho, o que a execução
//! gastou: uma entrada por execução do modelo — o orquestrador e o agente
//! interno de cada Story, que são processos `claude -p` separados (o custo de
//! um não inclui o do outro). Cada entrada sai do evento `result` do
//! `stream-json`, que traz custo, tokens, duração e turnos ACUMULADOS daquela
//! execução.
//!
//! No modo `--once` (frota) quem faz esta conta é o `fleet-runner` do sandbox,
//! a partir das mesmas linhas — aqui nada é reportado, para não contar em
//! dobro. O formato das entradas é o do `usage[]` do `fleet.run_status`.
//!
//! Melhor esforço do começo ao fim: contabilidade nunca muda o desfecho.

use serde_json::{json, Map, Value};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Teto de entradas por execução (o mesmo do protocolo da frota).
pub const MAX_ENTRIES: usize = 500;

/// Coletor das entradas do orquestrador — alimentado por quem lê o stdout do
/// executor (runner::stream_lines), lido no fim da execução.
#[derive(Debug, Clone, Default)]
pub struct UsageLog(Arc<Mutex<Vec<Value>>>);

impl UsageLog {
    /// Linha do stdout do orquestrador: vira entrada se for um `result`.
    pub fn observe(&self, line: &str) {
        if let Ok(mut entries) = self.0.lock() {
            if entries.len() >= MAX_ENTRIES {
                return;
            }
            let seq = entries.len();
            if let Some(e) = entry_of_line(line, None, seq, subscription()) {
                entries.push(e);
            }
        }
    }

    pub fn entries(&self) -> Vec<Value> {
        self.0.lock().map(|e| e.clone()).unwrap_or_default()
    }
}

/// Sem `ANTHROPIC_API_KEY` o Claude Code roda com a assinatura de quem está
/// logado, e o custo do `result` é um equivalente em dólar — não uma fatura.
fn subscription() -> bool {
    std::env::var("ANTHROPIC_API_KEY").map(|k| k.trim().is_empty()).unwrap_or(true)
}

/// Inteiro não negativo de um campo numérico (o JSON traz f64 em alguns).
fn int(v: Option<&Value>) -> Option<u64> {
    let n = v?.as_f64()?;
    (n.is_finite() && n >= 0.0).then(|| n.round() as u64)
}

/// Modelo que mais custou na execução (pode haver um auxiliar barato).
fn main_model(model_usage: Option<&Value>) -> Option<String> {
    let mut best: Option<(&String, f64)> = None;
    for (model, usage) in model_usage?.as_object()? {
        let cost = usage.get("costUSD").and_then(Value::as_f64).unwrap_or(0.0);
        if best.is_none_or(|(_, c)| cost > c) {
            best = Some((model, cost));
        }
    }
    best.map(|(m, _)| m.clone())
}

/// Número da Story de uma origem `story:<n>`.
fn story_of(origin: Option<&str>) -> Option<u64> {
    origin?.strip_prefix("story:")?.parse().ok().filter(|n| *n > 0)
}

/// Linha do `stream-json` → entrada de uso (função PURA). `None` para tudo que
/// não é um `result`. `origin`: `None` = o orquestrador; `story:<n>` = o agente
/// interno da Story, cuja entrada leva a issue dela.
pub fn entry_of_line(line: &str, origin: Option<&str>, seq: usize, subscription: bool) -> Option<Value> {
    if !line.contains("\"result\"") {
        return None; // atalho: quase nenhuma linha é
    }
    let v: Value = serde_json::from_str(line).ok()?;
    if v.get("type").and_then(Value::as_str) != Some("result") {
        return None;
    }
    let story = story_of(origin);
    let usage = v.get("usage");
    let field = |k: &str| int(usage.and_then(|u| u.get(k)));
    let duration = int(v.get("duration_ms"));
    let cost = v.get("total_cost_usd").and_then(Value::as_f64).filter(|c| c.is_finite() && *c >= 0.0);
    // A sessão do Claude Code identifica a execução; o contador cobre a falta.
    let session = v.get("session_id").and_then(Value::as_str).map(str::to_string)
        .unwrap_or_else(|| seq.to_string());
    let started = chrono::Utc::now() - chrono::Duration::milliseconds(duration.unwrap_or(0) as i64);

    let mut e = Map::new();
    e.insert("id".into(), json!(match story {
        Some(n) => format!("story-{n}-{session}"),
        None => format!("main-{session}"),
    }));
    e.insert("action".into(), json!(if story.is_some() { "dev-story" } else { "dev" }));
    e.insert("provider".into(), json!("anthropic"));
    e.insert("model".into(), json!(main_model(v.get("modelUsage")).unwrap_or_else(|| "unknown".into())));
    // O `result` não traz o início: recua a duração a partir de agora.
    e.insert("started_at".into(), json!(started.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)));
    let mut put = |k: &str, n: Option<u64>| {
        if let Some(n) = n {
            e.insert(k.into(), json!(n));
        }
    };
    put("duration_ms", duration);
    put("input_tokens", field("input_tokens"));
    put("output_tokens", field("output_tokens"));
    put("cache_read_tokens", field("cache_read_input_tokens"));
    put("cache_write_tokens", field("cache_creation_input_tokens"));
    put("num_turns", int(v.get("num_turns")));
    put("work_item", story);
    if let Some(c) = cost {
        e.insert("cost_usd".into(), json!(c));
        e.insert("cost_source".into(), json!(if subscription { "estimated" } else { "reported" }));
    }
    if v.get("is_error").and_then(Value::as_bool) == Some(true) {
        e.insert("is_error".into(), json!(true));
    }
    Some(Value::Object(e))
}

/// Entradas dos agentes internos das Stories: o `spec-wave implement` grava o
/// `stream-json` de cada um em `<stream_dir>/story-<n>.jsonl`. Tem de rodar
/// ANTES de o diretório da execução ser removido. Arquivo ilegível é pulado.
pub fn story_entries(stream_dir: &Path) -> Vec<Value> {
    let mut files: Vec<(u64, std::path::PathBuf)> = std::fs::read_dir(stream_dir)
        .map(|dir| dir.flatten().filter_map(|f| {
            let name = f.file_name().into_string().ok()?;
            let n: u64 = name.strip_prefix("story-")?.strip_suffix(".jsonl")?.parse().ok()?;
            Some((n, f.path()))
        }).collect())
        .unwrap_or_default();
    files.sort();
    let sub = subscription();
    let mut out = Vec::new();
    for (n, path) in files {
        let Ok(content) = std::fs::read_to_string(&path) else { continue };
        let origin = format!("story:{n}");
        for line in content.lines() {
            if out.len() >= MAX_ENTRIES {
                return out;
            }
            if let Some(e) = entry_of_line(line, Some(&origin), out.len(), sub) {
                out.push(e);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESULT: &str = r#"{"type":"result","subtype":"success","is_error":false,"session_id":"sess-abc","duration_ms":61500,"num_turns":12,"total_cost_usd":1.2345,"usage":{"input_tokens":1000,"output_tokens":500,"cache_read_input_tokens":9000,"cache_creation_input_tokens":700},"modelUsage":{"claude-haiku-4-5":{"costUSD":0.01},"claude-opus-4-8":{"costUSD":1.22}}}"#;

    #[test]
    fn result_do_orquestrador_vira_entrada() {
        let e = entry_of_line(RESULT, None, 0, false).unwrap();
        assert_eq!(e["id"], "main-sess-abc");
        assert_eq!(e["action"], "dev");
        assert_eq!(e["model"], "claude-opus-4-8");
        assert_eq!(e["duration_ms"], 61500);
        assert_eq!(e["input_tokens"], 1000);
        assert_eq!(e["output_tokens"], 500);
        assert_eq!(e["cache_read_tokens"], 9000);
        assert_eq!(e["cache_write_tokens"], 700);
        assert_eq!(e["num_turns"], 12);
        assert_eq!(e["cost_usd"], 1.2345);
        assert_eq!(e["cost_source"], "reported");
        assert!(e.get("work_item").is_none());
        assert!(e.get("is_error").is_none());
        assert!(chrono::DateTime::parse_from_rfc3339(e["started_at"].as_str().unwrap()).is_ok());
    }

    #[test]
    fn story_leva_a_issue_dela_e_assinatura_marca_estimado() {
        let failed = RESULT.replace(r#""is_error":false,"session_id":"sess-abc","#, r#""is_error":true,"#);
        let e = entry_of_line(&failed, Some("story:41"), 3, true).unwrap();
        assert_eq!(e["id"], "story-41-3"); // sem session_id, o contador desempata
        assert_eq!(e["action"], "dev-story");
        assert_eq!(e["work_item"], 41);
        assert_eq!(e["cost_source"], "estimated");
        assert_eq!(e["is_error"], true);
    }

    #[test]
    fn o_que_nao_e_result_nao_vira_entrada() {
        assert!(entry_of_line(r#"{"type":"assistant","message":{"content":[]}}"#, None, 0, false).is_none());
        // Texto que só MENCIONA "result".
        assert!(entry_of_line(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"\"result\""}]}}"#, None, 0, false).is_none());
        assert!(entry_of_line(r#"log solto com "result""#, None, 0, false).is_none());
        // Sem custo: entrada sem cost_usd nem cost_source (custo desconhecido).
        let e = entry_of_line(r#"{"type":"result","subtype":"error_max_turns"}"#, None, 7, true).unwrap();
        assert_eq!(e["id"], "main-7");
        assert_eq!(e["model"], "unknown");
        assert!(e.get("cost_usd").is_none() && e.get("cost_source").is_none());
    }

    #[test]
    fn coletor_guarda_so_os_results_e_respeita_o_teto() {
        let log = UsageLog::default();
        log.observe(r#"{"type":"assistant","message":{"content":[]}}"#);
        log.observe(RESULT);
        log.observe("linha de log");
        assert_eq!(log.entries().len(), 1);
        for _ in 0..(MAX_ENTRIES + 10) {
            log.observe(RESULT);
        }
        assert_eq!(log.entries().len(), MAX_ENTRIES);
    }

    #[test]
    fn stories_saem_dos_arquivos_do_stream_dir() {
        let dir = std::env::temp_dir().join(format!("swa-usage-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("story-12.jsonl"), format!("{{\"type\":\"assistant\"}}\n{RESULT}\n")).unwrap();
        std::fs::write(dir.join("story-7.jsonl"), format!("{RESULT}\nlinha quebrada {{\n")).unwrap();
        std::fs::write(dir.join("progress.jsonl"), RESULT).unwrap(); // não é de story
        let entries = story_entries(&dir);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(entries.len(), 2);
        // Ordem estável: por número da Story.
        assert_eq!(entries[0]["work_item"], 7);
        assert_eq!(entries[1]["work_item"], 12);
        assert_eq!(entries[1]["id"], "story-12-sess-abc");
        // Diretório que não existe: nada, sem erro.
        assert!(story_entries(&dir).is_empty());
    }
}
