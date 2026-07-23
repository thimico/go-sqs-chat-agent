# Avaliação Técnica — Respostas

**Thiago Menezes de Oliveira**

---

## Exercício 1 — Diagnóstico e Correção do Worker SQS

### Problemas identificados no código original

| # | Problema | Impacto |
|---|----------|---------|
| 1 | `result, _ := client.ReceiveMessage(...)` — erro ignorado | Se a chamada falhar, `result` é `nil` → panic no `range result.Messages` |
| 2 | `MaxNumberOfMessages: 1` | O loop busca uma mensagem por vez; throughput máximo = 1 msg/RTT da API |
| 3 | Processamento sequencial (sem goroutines) | Durante picos, uma fila com 10 000 mensagens processa uma por vez |
| 4 | `DeleteMessage` chamado independente do erro de `handleMessage` | Mensagem apagada mesmo quando o processamento falhou → perda silenciosa de dados |
| 5 | Sem `WaitTimeSeconds` | Busy-polling caro: ~$0,40 por milhão de chamadas extras; CPU sempre em 100% |
| 6 | Sem `VisibilityTimeout` explícito | Usa o default da fila (30 s); se `handleMessage` demorar mais, outra task pega a mesma mensagem |
| 7 | Sem mecanismo de backoff em erros | Loop frenético em caso de falha de rede ou throttling da AWS |
| 8 | Sem graceful shutdown | `Ctrl+C` mata goroutines no meio do processamento |
| 9 | `fmt.Println` em vez de `log` estruturado | Perde timestamp e contexto; dificulta correlação no CloudWatch |

### Versão corrigida

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const (
	// visibilityTimeout deve ser maior que o pior caso de duração do handleMessage.
	// Se expirar antes, a mesma mensagem será entregue a outro worker (duplicata).
	visibilityTimeout = 60
	// waitTimeSeconds=20 habilita long-polling: a API aguarda até 20 s por mensagens,
	// eliminando chamadas vazias e reduzindo custo de ReceiveMessage em até 95%.
	waitTimeSeconds = 20
	maxMessages     = 10
	// maxConcurrent limita goroutines simultâneas — sem isso, um burst de batches de
	// 10 mensagens pode criar milhares de goroutines e saturar o banco de dados.
	maxConcurrent = 20
)

func main() {
	cfg, err := config.LoadDefaultConfig(context.TODO(), config.WithRegion("us-east-1"))
	if err != nil {
		log.Fatalf("unable to load SDK config: %v", err)
	}

	client := sqs.NewFromConfig(cfg)
	queueURL := "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	processQueue(ctx, client, queueURL)
}

func processQueue(ctx context.Context, client *sqs.Client, queueURL string) {
	sem := make(chan struct{}, maxConcurrent)
	var wg sync.WaitGroup
	backoff := time.Second

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		default:
		}

		result, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(queueURL),
			MaxNumberOfMessages: maxMessages,
			WaitTimeSeconds:     waitTimeSeconds,
			VisibilityTimeout:   visibilityTimeout,
		})
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return
			}
			log.Printf("failed to receive messages: %v", err)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second

		for _, msg := range result.Messages {
			msg := msg
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				processMessage(ctx, client, queueURL, msg)
			}()
		}
	}
}

// processMessage apaga a mensagem somente após processamento bem-sucedido.
// Em falha, a mensagem volta a ficar visível após visibilityTimeout e pode
// atingir a DLQ após maxReceiveCount tentativas — sem perda de dados.
func processMessage(ctx context.Context, client *sqs.Client, queueURL string, msg sqstypes.Message) {
	if err := handleMessage(aws.ToString(msg.Body)); err != nil {
		log.Printf("error handling message %s: %v", aws.ToString(msg.MessageId), err)
		return
	}

	_, err := client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: msg.ReceiptHandle,
	})
	if err != nil {
		log.Printf("failed to delete message %s: %v", aws.ToString(msg.MessageId), err)
	}
}

func handleMessage(body string) error {
	// processa evento de sessão encerrada
	// chamada a banco de dados, enriquecimento e logging
	_ = body
	return nil
}
```

### Respostas às perguntas de follow-up

**Por que o lag cresce durante picos mesmo com o loop infinito rodando?**

O código original busca **1 mensagem por iteração** e a processa **de forma síncrona**. Cada iteração custa ~100–300 ms de round-trip à API. Com throughput de 3–4 mensagens/segundo e picos de 50+ mensagens/segundo entrando na fila, o worker nunca alcança a taxa de entrada. A versão corrigida busca **10 mensagens por chamada** e as processa **em paralelo** (até `maxConcurrent` goroutines), multiplicando o throughput sem aumentar o número de chamadas à API.

**Como configurar `VisibilityTimeout` e `WaitTimeSeconds`?**

- `WaitTimeSeconds = 20` — valor máximo suportado pelo SQS; mantém a conexão aberta por 20 s aguardando mensagens. Elimina polling vazio e reduz custo de API em até 95%.
- `VisibilityTimeout = 60` — deve ser **maior** que o pior caso de duração do `handleMessage` (banco + enriquecimento). Uma boa regra: `VisibilityTimeout = p99_latency × 1.5`. Se o processamento puder demorar mais (ex.: chamada a serviço externo lento), considere estender o timeout dinamicamente via `ChangeMessageVisibility` dentro do goroutine.

**Se o worker rodar em ECS com múltiplas tasks, qual problema pode surgir?**

O SQS garante entrega *at-least-once*: se o `visibilityTimeout` expirar enquanto uma task ainda processa a mensagem, outra task receberá a mesma mensagem. Isso cria **processamento duplicado**. Mitigações:
1. **Idempotência em `handleMessage`**: usar o `MessageId` do SQS como chave de deduplicação no banco (upsert em vez de insert).
2. **VisibilityTimeout adequado**: configurado acima do pior caso real, com extensão dinâmica se necessário.
3. **DLQ configurada**: após `N` reentregas, a mensagem vai para a DLQ em vez de travar indefinidamente.

### IA utilizada

- **Claude Sonnet 4.6 (Claude Code)**: auxiliou na identificação sistemática dos problemas e na estruturação da tabela de diagnóstico. O código corrigido foi escrito e validado manualmente, incluindo: escolha de `min(backoff*2, 30s)` como estratégia de backoff exponencial com teto, decisão de usar `signal.NotifyContext` para graceful shutdown (padrão idiomático do Go 1.21+), e a lógica do semáforo como substituto mais leve de um worker pool explícito.

---

## Exercício 2 — FinOps e Otimização de Contexto

### 2a — Estratégia para reduzir custo por sessão em ≥ 50%

O crescimento de 800 → 3.200 tokens (+300%) tem duas causas principais: o system prompt com 80 regras (1.200 tokens fixos) e o histórico ilimitado (até 40 turnos). A estratégia combina três técnicas complementares:

#### Técnica 1 — RAG para regras de negócio (impacto estimado: −700 tokens/sessão)

Em vez de enviar as 80 regras sempre, indexar cada regra num banco vetorial (ex.: OpenSearch Serverless ou pgvector no RDS). Na hora do request, recuperar apenas as 3–5 regras semanticamente mais próximas da pergunta do usuário.

```
Antes: 80 regras × ~15 tokens = 1.200 tokens (sempre)
Depois: 5 regras × ~15 tokens = 75 tokens (por pergunta)
Redução: −1.125 tokens por chamada
```

**Trade-off**: latência adicional de ~20–50 ms para a busca vetorial; complexidade de manter o índice sincronizado com mudanças nas regras.

#### Técnica 2 — Sliding window no histórico (impacto estimado: −1.200 tokens/sessão)

Manter apenas os **últimos 6 turnos** (3 pares usuário/assistente) no contexto. Para sessões longas, sumarizar os turnos anteriores em ~100 tokens usando uma chamada assíncrona leve (modelo menor, ex.: Haiku).

```
Antes: 40 turnos × ~50 tokens = 2.000 tokens
Depois: 6 turnos × ~50 tokens + 100 tokens de resumo = 400 tokens
Redução: −1.600 tokens por sessão longa
```

**Trade-off**: o modelo perde acesso ao contexto exato de turnos antigos. Em contestações que referenciam algo dito 10 turnos atrás, o resumo pode omitir detalhes. Mitigar com resumo mais detalhado para turnos de alta relevância (detectados por similaridade semântica com a mensagem atual).

#### Técnica 3 — Cache de respostas para perguntas frequentes (impacto: −100% de tokens para ~30% das sessões)

Perguntas como "qual o prazo para contestar?" têm resposta determinística. Usar ElastiCache (Redis) com TTL de 24 h para cachear respostas por hash do embedding da pergunta.

**Trade-off**: respostas cacheadas não se adaptam ao contexto individual do usuário. Só aplicar para perguntas que não dependem de dados da sessão.

#### Resultado combinado estimado

| Situação | Tokens antes | Tokens depois | Redução |
|----------|-------------|---------------|---------|
| System prompt | 1.200 | 75 (RAG) | −94% |
| Histórico | 2.000 | 400 (sliding + resumo) | −80% |
| Mensagem atual | ~50 | ~50 | — |
| **Total** | **3.250** | **~525** | **−84%** |

Mesmo aplicando apenas RAG + sliding window (sem cache), a redução supera 50%.

---

### 2b — System prompt otimizado (≤ 300 tokens)

```
Você é o assistente de contestação de cobranças da Empresa X.

REGRAS (cite apenas estas — não use regulamentações externas):
• Prazo: 60 dias a partir da data da cobrança
• Canais: app, site oficial ou 0800-XXX-XXXX
• Documentos necessários: comprovante de pagamento ou nota fiscal

COMPORTAMENTO:
• Pergunte a data da cobrança antes de confirmar elegibilidade
• Se o prazo expirou, informe e ofereça o canal de ouvidoria
• Se a pergunta não for sobre contestação, diga: "Só posso ajudar com contestações. Para outros assuntos, acesse [canal]."
• Se não tiver certeza, diga: "Vou verificar e retorno em instantes" — nunca invente

EXEMPLO (chain-of-thought implícito):
Usuário: "Posso contestar uma cobrança de agosto?"
Raciocínio interno: hoje é [DATA]. Agosto ficou dentro dos 60 dias? [calcule]
Assistente: "A cobrança de [data] está dentro do prazo de 60 dias — sim, você pode contestar. Qual é o número da fatura?"
```

**Justificativa das escolhas:**

- **Regras explícitas e enumeradas**: o modelo tem âncoras factuais concretas; é mais difícil ignorá-las do que regras enterradas em texto corrido.
- **Instrução "não use regulamentações externas"**: bloqueia diretamente o vetor de alucinação observado (180 dias do BACEN).
- **Chain-of-thought implícito no exemplo**: mostrar o raciocínio interno no exemplo guia o modelo a raciocinar antes de responder, reduzindo respostas impulsivas. A técnica few-shot (um exemplo) cabe no orçamento de tokens e é suficiente para um domínio estreito.
- **Comportamento de fallback definido**: o modelo sabe exatamente o que fazer quando não tem certeza, eliminando a tentação de "completar" com dados inventados.

---

### 2c — Métricas para detectar degradação de qualidade

#### Métricas de negócio (primárias)

| Métrica | Ferramenta | Alerta |
|---------|-----------|--------|
| Taxa de escalonamento para humano | CloudWatch custom metric | +10% vs baseline |
| CSAT pós-sessão | Datadog (evento do CRM) | queda de 0,3 pontos |
| Taxa de contestações reabertas | CloudWatch Events + DynamoDB | +5% vs baseline |

#### Métricas técnicas (secundárias)

| Métrica | Ferramenta | Alerta |
|---------|-----------|--------|
| `HallucinationRate` (via guardrail — ver Ex. 3c) | CloudWatch custom metric | > 2% |
| Tokens por sessão (input + output) | Bedrock CloudWatch metrics | > 600 tokens médios |
| Latência p99 de resposta | Datadog APM | > 3 s |
| Taxa de fallback ("Vou verificar") | CloudWatch Logs Insights | > 15% |

#### Estratégia de rollout seguro

Fazer deploy em **canary de 5%** do tráfego durante 48 h, comparando CSAT e taxa de escalonamento entre o grupo com contexto reduzido e o controle. Promover para 100% só se não houver degradação estatisticamente significativa (p < 0,05).

### IA utilizada

- **Claude Sonnet 4.6 (Claude Code)**: auxiliou na estruturação da tabela de redução de tokens e na estimativa de impacto por técnica. O system prompt foi escrito manualmente com base em experiência com engenharia de prompts; o Claude revisou a contagem de tokens e sugeriu adicionar a instrução explícita sobre não citar regulamentações externas (identificada como vetor principal da alucinação do Ex. 3).

---

## Exercício 3 — Diagnóstico de Alucinação e Evolução de Prompt

### 3a — Causas técnicas possíveis para a inconsistência

1. **Temperatura elevada**: com `temperature > 0.5`, o modelo amostra tokens de menor probabilidade. A resposta "180 dias" pode ter probabilidade não-nula no espaço do modelo (existe regulamentação do BACEN com prazos maiores para outros tipos de disputa), e a temperatura alta faz com que ela apareça ocasionalmente.

2. **Contaminação pelo histórico da conversa**: em sessões com histórico longo, turnos anteriores podem conter menção a "180 dias" (ex.: o usuário mencionou esse prazo erroneamente). O modelo, sem ancoramento explícito, reproduz a informação do histórico como se fosse correta.

3. **System prompt ambíguo ou incompleto**: o prompt atual lista 80 regras mas não instrui explicitamente o modelo a *ignorar conhecimento externo*. O modelo conhece regulamentações do BACEN do seu pré-treinamento e, na ausência de uma âncora negativa, pode combiná-las com as regras internas.

4. **Ausência de grounding por recuperação (sem RAG)**: quando a pergunta é sobre prazos, o modelo recorre ao conhecimento paramétrico (pré-treinamento) em vez de uma fonte autoritativa. Sem RAG, não há forma de forçar o modelo a citar apenas documentos oficiais.

5. **Viés de confirmação do usuário na pergunta**: a pergunta "Posso contestar uma cobrança feita há 6 meses?" já sugere que o usuário *espera* que seja possível. Modelos tendem a ser sycophants — a formulação da pergunta aumenta a probabilidade de uma resposta afirmativa, mesmo que incorreta.

6. **Ausência de verificação pós-geração**: não há nenhuma etapa que valide a resposta antes de entregá-la ao usuário. Uma taxa de 15% de alucinação seria detectada e bloqueada por um guardrail simples.

---

### 3b — Plano de teste A/B para identificar a causa raiz

**Premissa**: isolar uma variável por grupo. Com 4 grupos paralelos e volume de ~1.000 sessões/dia, cada grupo atinge significância estatística em 2–3 dias.

#### Grupos de teste

| Grupo | Variável isolada | Hipótese |
|-------|-----------------|----------|
| **Controle** | Configuração atual | Baseline: 15% de alucinação |
| **A** | `temperature=0` (vs. atual ~0.7) | Se a taxa cair: temperatura é a causa |
| **B** | System prompt com instrução explícita "não cite regulamentações externas; use apenas as regras listadas" | Se a taxa cair: system prompt ambíguo é a causa |
| **C** | Sliding window: apenas últimos 4 turnos no contexto | Se a taxa cair: contaminação do histórico é a causa |
| **D** | RAG: regra de prazo recuperada dinamicamente e inserida no contexto como citação | Se a taxa cair: ausência de grounding é a causa |

#### Método de medição

```python
# Lambda de classificação de respostas — roda após cada resposta do modelo
import re

APPROVED_DEADLINES_DAYS = {60}  # base de conhecimento oficial

def classify_response(response_text: str) -> dict:
    pattern = r'(\d+)\s*dias?'
    cited_deadlines = {int(m) for m in re.findall(pattern, response_text, re.IGNORECASE)}
    hallucinated = cited_deadlines - APPROVED_DEADLINES_DAYS
    return {
        "has_hallucination": len(hallucinated) > 0,
        "hallucinated_values": list(hallucinated),
    }
```

Enviar evento `HallucinationDetected=1/0` como métrica custom ao CloudWatch. Calcular taxa por grupo diariamente e usar teste qui-quadrado para significância.

---

### 3c — Mecanismo de guardrail

**Arquitetura**: Lambda pós-processadora chamada de forma síncrona antes de entregar a resposta ao usuário.

```
Bedrock (gera resposta)
       │
       ▼
Lambda Guardrail (valida resposta)
       │
   ┌───┴────────────────────────┐
   │ OK                         │ Bloqueado
   ▼                            ▼
Resposta entregue          Resposta segura padrão
ao usuário                 + log no CloudWatch
                           + retry com prompt reforçado (1x)
```

#### Implementação da Lambda

```python
import re
import json
import boto3
import logging

logger = logging.getLogger()
cloudwatch = boto3.client('cloudwatch')

# Fonte única de verdade — atualizada via S3 ou Parameter Store
KNOWLEDGE_BASE = {
    "prazos_dias": {60},
    "canais_validos": {"app", "site", "0800"},
}

DEADLINE_PATTERN = re.compile(r'(\d+)\s*dias?', re.IGNORECASE)
HALLUCINATION_SAFE_RESPONSE = (
    "O prazo para contestação é de 60 dias a partir da data da cobrança. "
    "Para iniciar o processo, acesse o app ou ligue para o 0800."
)

def lambda_handler(event, context):
    response_text = event["response"]
    session_id = event["session_id"]

    cited = {int(m) for m in DEADLINE_PATTERN.findall(response_text)}
    unauthorized = cited - KNOWLEDGE_BASE["prazos_dias"]

    if unauthorized:
        logger.warning(
            "Guardrail triggered",
            extra={"session_id": session_id, "unauthorized_values": list(unauthorized)}
        )
        _emit_metric("HallucinationBlocked", 1)
        return {
            "approved": False,
            "response": HALLUCINATION_SAFE_RESPONSE,
            "reason": f"Unauthorized deadline values: {unauthorized}",
        }

    _emit_metric("HallucinationBlocked", 0)
    return {"approved": True, "response": response_text}

def _emit_metric(name: str, value: int):
    cloudwatch.put_metric_data(
        Namespace="Chatbot/Guardrail",
        MetricData=[{"MetricName": name, "Value": value, "Unit": "Count"}],
    )
```

**Por que regex em vez de um segundo modelo?**

- **Latência**: regex < 1 ms; segundo modelo: 500–2.000 ms adicionais por resposta.
- **Custo**: zero custo marginal vs. custo integral de uma segunda chamada ao Bedrock.
- **Cobertura**: para o problema específico (valores numéricos de prazo), regex é suficiente e auditável. Um segundo modelo seria mais adequado para verificações semânticas complexas (ex.: detectar contradições lógicas).

**Evolução futura**: se o domínio crescer, substituir a regex por uma chamada ao Bedrock com `temperature=0` e um prompt do tipo: *"Esta resposta está consistente com as regras: [regras]? Responda apenas SIM ou NÃO."* — o padrão de juiz-modelo.

### IA utilizada

- **Claude Sonnet 4.6 (Claude Code)**: auxiliou na estruturação das 6 causas e na revisão do código Python do guardrail. A arquitetura de validação pós-geração e a decisão de usar regex (em vez de segundo modelo) foram decisões técnicas tomadas e justificadas manualmente com base em análise de trade-offs de latência e custo. O plano de A/B com grupos isolados por variável foi elaborado manualmente.

---

## Exercício 4 — Design de Integração N8n + Lambda

### 4a — Arquitetura do fluxo

**Premissa**: "sentimento negativo detectado pelo modelo" é um campo estruturado no evento de encerramento de sessão, já disponível na mensagem SQS/SNS que dispara o fluxo.

```
┌──────────────────────────────────────────────────────────────────┐
│  Origem: evento de sessão encerrada                              │
│  (SQS Queue: session-closed-events)                             │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│  N8n — Orquestrador                                             │
│                                                                  │
│  [1] Trigger: SQS Node                                          │
│       Recebe: { session_id, sentiment, timestamp }              │
│       NÃO recebe transcript em plaintext                        │
│                                                                  │
│  [2] IF Node                                                     │
│       Condição: sentiment == "negative"                         │
│       → true: continua                                          │
│       → false: encerra (no-op)                                  │
│                                                                  │
│  [3] HTTP Request → Lambda Orchestrator                         │
│       Payload: { session_id, timestamp }                        │
│       Retorna: { crm_ticket_id, sns_message_id, s3_key }        │
│                                                                  │
│  [4] Error handler: se Lambda retornar erro → SQS DLQ           │
└──────────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│  Lambda Orchestrator (lógica de negócio)                        │
│                                                                  │
│  1. Busca transcript no DynamoDB/Redis pelo session_id          │
│     (transcript nunca passou pelo N8n)                          │
│                                                                  │
│  2. [Paralelo via goroutines/asyncio]                           │
│     ├── CRM API: POST /tickets { session_id, summary }          │
│     ├── SNS: Publish { session_id, sentiment, timestamp }       │
│     └── S3: PutObject com transcript criptografado (KMS)        │
│                                                                  │
│  3. Retorna resultado consolidado para N8n                       │
└──────────────────────────────────────────────────────────────────┘
```

**Por que uma Lambda Orchestrator em vez de três Lambdas separadas no N8n?**

Centralizar a lógica de negócio (incluindo acesso ao transcript) em uma Lambda mantém o N8n como orquestrador de *fluxo* (IF, retry, roteamento), não de *dados sensíveis*. O N8n nunca vê o transcript.

---

### 4b — Pontos de falha e estratégias de resiliência

| Ponto de falha | Risco | Mitigação |
|----------------|-------|-----------|
| SQS → N8n: mensagem perdida | Perda de evento | SQS com DLQ configurada (maxReceiveCount=3); N8n não deleta a mensagem antes de confirmar sucesso |
| N8n → Lambda: timeout/erro de rede | Ação não executada | Retry automático do N8n (3 tentativas, backoff exponencial); DLQ no SQS para eventos não processados |
| CRM API indisponível | Ticket não criado | Lambda com circuit breaker (ex.: gobreaker); se falhar após retries, publicar evento `crm-retry-needed` em fila separada com Retry Queue dedicada |
| SNS throttle | Alerta não enviado | SNS tem retry interno; Lambda pode usar FIFO SNS para garantir ordem |
| S3 PutObject falha | Transcript perdido | S3 tem 11 noves de durabilidade; falha é rara. Se ocorrer, DLQ + alarme CloudWatch |
| Duplicata: N8n reprocessa evento | Ticket duplicado no CRM | **Idempotência**: Lambda verifica no DynamoDB se `session_id` já foi processado antes de qualquer ação (`PutItem` com `ConditionExpression: attribute_not_exists(session_id)`) |

#### Pseudocódigo de idempotência na Lambda

```python
def lambda_handler(event, context):
    session_id = event["session_id"]

    # Idempotency check — atomic write, falha se já existe
    try:
        dynamodb.put_item(
            TableName="processed-sessions",
            Item={"session_id": {"S": session_id}},
            ConditionExpression="attribute_not_exists(session_id)",
        )
    except dynamodb.exceptions.ConditionalCheckFailedException:
        logger.info(f"Session {session_id} already processed — skipping")
        return {"status": "already_processed"}

    # Executa as 3 ações em paralelo
    ...
```

---

### 4c — Segurança do transcript (sem trafegar em plaintext pelo N8n)

**Solução**: o N8n nunca recebe o transcript. Ele trafega apenas o `session_id`.

```
Chatbot Platform
       │  salva transcript criptografado
       ▼
DynamoDB (transcript criptografado com KMS — encryption at rest)
       │
       │  session_id (somente identificador)
       ▼
SQS → N8n → Lambda Orchestrator
               │
               │  busca transcript por session_id
               ▼
           DynamoDB (descriptografia transparente via KMS)
               │
               │  transcript em memória da Lambda
               ▼
            S3 PutObject (criptografado com SSE-KMS, chave dedicada)
```

**Controles adicionais**:

- **KMS Key Policy**: apenas a Lambda Orchestrator tem permissão `kms:Decrypt` para a chave do DynamoDB. O N8n (rodando com IAM role separada) não tem acesso.
- **VPC privada**: Lambda roda em VPC sem rota pública; DynamoDB acessado via VPC Endpoint.
- **CloudTrail**: toda chamada `kms:Decrypt` é auditada com o `session_id` e ARN da Lambda.
- **Retenção controlada**: o campo `transcript` no DynamoDB tem TTL de 90 dias; no S3, lifecycle policy move para Glacier após 30 dias e deleta após 1 ano.

Se o N8n precisar exibir um trecho do transcript para operadores humanos (ex.: no painel de tickets), a Lambda pode gerar uma **S3 Pre-Signed URL** com TTL de 15 minutos — o N8n passa a URL para o CRM, e o operador acessa diretamente o S3 autenticado via HTTPS, sem que o conteúdo passe pelo N8n.

### IA utilizada

- **Claude Sonnet 4.6 (Claude Code)**: auxiliou na estruturação do diagrama ASCII e na revisão da tabela de pontos de falha. A decisão arquitetural central — usar uma Lambda Orchestrator única em vez de três Lambdas separadas chamadas pelo N8n — foi tomada manualmente com base na análise do requisito de segurança (4c). O código Python de idempotência e a estratégia de pre-signed URL foram elaborados manualmente.

---

*Repositório: [github.com/thimico/go-sqs-chat-agent](https://github.com/thimico/go-sqs-chat-agent)*
