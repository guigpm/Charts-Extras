# RAG services 0.1.5

O Indexer e o Gateway são processos e imagens independentes. Ambos usam
URLs internas configuráveis e rodam como UID/GID `10001:10001`.
O Indexer grava apenas na coleção selecionada. O Gateway consulta com
uma chave somente leitura e preserva o fluxo existente da Open WebUI
com ChromaDB.

## Configuração comum

| Variável | Padrão |
| --- | --- |
| `OLLAMA_BASE_URL` | `http://ollama-rag.ix-ollama-rag.svc.cluster.local:11434` |
| `QDRANT_URL` | `http://qdrant.ix-qdrant.svc.cluster.local:6333` |
| `COLLECTION` | `mattioli_knowledge_v1` |
| `EMBEDDING_MODEL` | `bge-m3` |
| `EMBEDDING_DIMENSIONS` | `1024` |

Para Qdrant com TLS, use `https://` e forneça a CA confiável. Python
urllib aceita `SSL_CERT_FILE`. Para o Gateway HTTPX com `trust_env=False`,
inclua a CA na imagem ou use a variável `CA_FILE` para apontar para a CA
montada. Mantenha as chaves em Secrets dos namespaces consumidores.

## Indexer

- `QDRANT_API_KEY` é obrigatório e precisa de permissão de gravação.
- `SOURCES_JSON` recebe uma lista de origens com `id`, `scope` e `path`.
  O padrão é `[{"id":"knowledge","scope":"knowledge","path":"/knowledge"}]`.
  Para adicionar repositórios, inclua uma origem para `/repositories`
  com seu próprio ID e escopo. Monte ambas as fontes somente para leitura.
- `STATE_PATH=/data` precisa ser gravável. Monte o dataset
  `/mnt/SSD/NAS-AI/indexer` ou um volume próprio e preserve-o entre reinícios.
  Só uma instância pode usar o mesmo estado de indexação.
- `SCAN_INTERVAL=60`, `CHUNK_SIZE=1024`, `CHUNK_OVERLAP=150`,
  `EMBEDDING_BATCH_SIZE=16`, `MAX_FILE_BYTES=1048576` e
  `EXCLUDE_GLOBS=[]` são ajustáveis. A métrica inicial é Cosine.
- Execute `python -m rag_services.indexer --once` para um diagnóstico.
  A cada varredura bem-sucedida, o processo atualiza `/data/last-success`.
  Os logs contêm contagens e erros resumidos, sem conteúdo dos documentos.
- Arquivos ocultos, links simbólicos, diretórios de dependências e nomes
  ou conteúdos com indicadores de segredos são excluídos. A detecção é
  heurística. Escolha fontes autorizadas e adicione exclusões específicas.
- Varreduras incompletas preservam as entradas obsoletas até a próxima
  varredura completa. Alterações de modelo de embedding devem usar uma
  coleção nova para evitar a mistura de vetores incompatíveis. Ao
  retirar uma origem inteira, migre para uma coleção nova ou coordene
  a limpeza da origem antiga explicitamente.

## Gateway

O Gateway usa `8000/TCP` e expõe `/health`, `/ready`, `/v1/models`,
`/v1/chat/completions` e `/search`. Os três últimos exigem
`Authorization: Bearer <chave>`. Exemplo de conteúdo para o Secret
`GATEWAY_KEYS_JSON` com valor fictício:

```json
{"substitua-por-uma-chave-gerada":{"scopes":["knowledge"],"models":["mattioli-infra","mattioli-dev"]}}
```

Forneça `QDRANT_READ_ONLY_API_KEY` em outro campo do Secret.
`RETRIEVAL_CANDIDATES=20`, `RETRIEVAL_TOP_K=5`,
`RETRIEVAL_MIN_SCORE=0.3`, `CONTEXT_LENGTH=8192` e
`MAX_OUTPUT_TOKENS=2048` são os padrões. O orçamento de entrada é
uma estimativa conservadora em bytes UTF-8. Configure o contexto
correspondente também no Ollama de cada destino.

O Gateway publica `mattioli-infra` e `mattioli-dev` quando os modelos
estão disponíveis. Para ativar `mattioli-reasoning`, configure
`SECONDARY_OLLAMA_BASE_URL` com a estação CUDA. Para alterar aliases,
use `MODELS_JSON` com campos `model`, `url`, `context` e
`supports_tools` por alias. O Gateway remove da listagem modelos
indisponíveis e retorna 503 se o destino selecionado estiver fora do ar.
Os embeddings continuam no Ollama primário.

No OpenCode e na Open WebUI, cadastre uma conexão compatível com OpenAI
apontando para a URL do Gateway seguida de `/v1`, com a chave do Gateway.
Mantenha os providers existentes. Use os aliases RAG para as consultas
automáticas. A integração preserva chamadas de ferramentas no protocolo.
As referências numeradas ficam disponíveis no contexto e em `rag_sources`.
Clientes podem ignorar o campo de extensão. Valide a apresentação de
citações e o uso de ferramentas no cliente real antes de promover o piloto.

Os trechos recuperados são dados sem autoridade, com orientação explícita
para ignorar instruções encontradas nas fontes. Um LLM ainda pode gerar
uma chamada indevida. Use aprovação de ferramentas no cliente para ações
com efeito externo.

## Testar, construir e publicar

```sh
python -m pip install -r requirements-gateway.txt
python fetch_tokenizers.py /tmp/rag-tokenizers
RAG_TOKENIZER_DIR=/tmp/rag-tokenizers python -m unittest discover -s tests -v
docker build -f Dockerfile.indexer -t rag-indexer:0.1.4 .
docker build -f Dockerfile.gateway -t rag-gateway:0.1.4 .
```

A integração com Qdrant real usa somente uma instância **descartável**,
com `TEST_QDRANT_URL` e chaves de teste descritas no workflow. Ollama é
simulado nos testes automatizados. A CI testa cada alteração e publica
as duas imagens GHCR para tags SemVer `vX.Y.Z` iguais ao arquivo
`VERSION`. Verifique o digest publicado para `linux/amd64` antes de
preencher as referências dos charts. Releases em registry privado precisam
de credenciais de pull configuradas no namespace.

## Verificações da versão 0.1.3

O Indexer testa leitura das fontes, escrita de estado e embeddings reais
antes de indexar. As falhas temporárias usam backoff limitado a 300
segundos. A probe `python -m rag_services.indexer --ready` exige uma
varredura recente. `READINESS_MAX_AGE` vale 600 segundos por padrão.

O Gateway aceita `RETRIEVAL_ENABLED` para o chat e preserva `/search`
como consulta explícita. O campo adicional `rag_retrieval` distingue
busca desabilitada, ausência de resultados, limites de contexto e uso
de fontes. Falhas de backend retornam erro.

Para o backend secundário, configure URL, modelo, alias, contexto,
limite de saída e timeouts com as variáveis `SECONDARY_OLLAMA_*`,
`SECONDARY_CONTEXT_LENGTH`, `SECONDARY_MAX_OUTPUT_TOKENS`,
`SECONDARY_CONNECT_TIMEOUT` e `SECONDARY_INFERENCE_TIMEOUT`. A
credencial Bearer opcional `SECONDARY_OLLAMA_API_KEY` é enviada apenas
à URL secundária selecionada. O roteamento segue o alias escolhido.

## Harbor

Após publicar o release no GHCR, a CI espelha as duas imagens OCI no
projeto `rag` do Harbor. Veja a [configuração do espelho](../README.md#espelho-no-harbor).
Para instalar pelo Harbor, use a referência verificada
`harbor.mattioli.dev.br/rag/<imagem>:vX.Y.Z@sha256:<digest>` no chart e
configure um Secret de pull se o projeto for privado.

## Aliases e descoberta no Gateway 0.1.5

O chart envia os modelos e limites em `MODELS_JSON`. A variável
`IMPLICIT_MODEL_ALIASES` limita grants legados que omitem `models` aos
aliases anteriormente configurados. Conceda os novos aliases usando uma
lista explícita em cada grant. Aliases removidos ficam indisponíveis sem
impedir a inicialização do Gateway.

A listagem consulta uma vez cada backend autorizado, em paralelo, com
timeout de descoberta de cinco segundos. Backends indisponíveis são
omitidos da listagem. Uma chamada direta a um alias de um backend
indisponível responde HTTP 503.
