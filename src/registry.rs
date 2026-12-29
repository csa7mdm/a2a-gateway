use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::config::{AgentTarget, GatewayConfig, SkillSummary};

#[derive(Debug, Clone)]
pub struct RegisteredAgent {
    pub target: AgentTarget,
    pub healthy: bool,
    pub skills: Vec<SkillSummary>,
    pub streaming: bool,
}

/// Thread-safe registry of upstream A2A agents and their discovered skills.
#[derive(Clone)]
pub struct AgentRegistry {
    inner: Arc<RwLock<BTreeMap<String, RegisteredAgent>>>,
    gateway_name: String,
    gateway_description: String,
    public_url: String,
}

impl AgentRegistry {
    pub fn from_config(cfg: &GatewayConfig) -> Self {
        let mut map = BTreeMap::new();
        for target in &cfg.agents {
            map.insert(
                target.id.clone(),
                RegisteredAgent {
                    skills: target.fallback_skills.clone(),
                    healthy: true,
                    streaming: true,
                    target: target.clone(),
                },
            );
        }
        Self {
            inner: Arc::new(RwLock::new(map)),
            gateway_name: cfg.name.clone(),
            gateway_description: cfg.description.clone(),
            public_url: cfg.public_url.trim_end_matches('/').to_string(),
        }
    }

    pub async fn get(&self, id: &str) -> Option<RegisteredAgent> {
        self.inner.read().await.get(id).cloned()
    }

    pub async fn list(&self) -> Vec<RegisteredAgent> {
        self.inner.read().await.values().cloned().collect()
    }

    pub async fn healthy_count(&self) -> usize {
        self.inner
            .read()
            .await
            .values()
            .filter(|a| a.healthy)
            .count()
    }

    pub async fn mark_unhealthy(&self, id: &str) {
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(id) {
            entry.healthy = false;
        }
    }

    pub fn spawn_health_check_loop(
        &self,
        client: reqwest::Client,
        interval: std::time::Duration,
    ) -> tokio::task::JoinHandle<()> {
        let registry = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                registry.refresh_cards(&client).await;
            }
        })
    }

    /// Fetch `/.well-known/agent-card.json` from each registered upstream agent
    /// and update its cached skills, streaming capability, and health flag.
    pub async fn refresh_cards(&self, client: &reqwest::Client) {
        let targets: Vec<(String, String)> = {
            let guard = self.inner.read().await;
            guard
                .iter()
                .map(|(id, agent)| {
                    let card_url = agent.target.card_url.clone().unwrap_or_else(|| {
                        let base = agent.target.url.trim_end_matches('/');
                        format!("{base}/.well-known/agent-card.json")
                    });
                    (id.clone(), card_url)
                })
                .collect()
        };

        for (id, card_url) in targets {
            match client.get(&card_url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(card) = resp.json::<Value>().await {
                        let skills = extract_skills(&id, &card);
                        let streaming = card
                            .pointer("/capabilities/streaming")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let mut guard = self.inner.write().await;
                        if let Some(entry) = guard.get_mut(&id) {
                            entry.healthy = true;
                            entry.streaming = streaming;
                            if !skills.is_empty() {
                                entry.skills = skills;
                            }
                        }
                    }
                }
                _ => {
                    let mut guard = self.inner.write().await;
                    if let Some(entry) = guard.get_mut(&id) {
                        entry.healthy = false;
                    }
                }
            }
        }
    }

    /// Build a deterministic A2A v1.0 aggregated Agent Card for the gateway.
    pub async fn aggregated_agent_card(&self) -> Value {
        let guard = self.inner.read().await;
        let mut skills = Vec::new();
        let mut any_streaming = false;

        for (agent_id, agent) in guard.iter() {
            if !agent.healthy {
                continue;
            }
            any_streaming |= agent.streaming;
            for skill in &agent.skills {
                let mut tags = skill.tags.clone();
                let agent_tag = format!("agent:{agent_id}");
                if !tags.contains(&agent_tag) {
                    tags.push(agent_tag);
                }
                skills.push(json!({
                    "id": format!("{agent_id}:{}", skill.id),
                    "name": skill.name,
                    "description": skill.description,
                    "tags": tags,
                }));
            }
        }

        json!({
            "name": self.gateway_name,
            "description": self.gateway_description,
            "version": env!("CARGO_PKG_VERSION"),
            "supportedInterfaces": [
                {
                    "url": format!("{}/agents/{{agent_id}}", self.public_url),
                    "protocolBinding": "JSONRPC",
                    "protocolVersion": "1.0"
                }
            ],
            "capabilities": {
                "streaming": any_streaming,
                "pushNotifications": false,
                "extendedAgentCard": false
            },
            "defaultInputModes": ["text/plain", "application/json"],
            "defaultOutputModes": ["text/plain", "application/json"],
            "skills": skills
        })
    }
}

fn extract_skills(agent_id: &str, card: &Value) -> Vec<SkillSummary> {
    let Some(arr) = card.get("skills").and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            let id = item.get("id")?.as_str()?.to_string();
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(&id)
                .to_string();
            let description = item
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let tags = item
                .get("tags")
                .and_then(Value::as_array)
                .map(|t| {
                    t.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_else(|| vec![agent_id.to_string()]);
            Some(SkillSummary {
                id,
                name,
                description,
                tags,
            })
        })
        .collect()
}
