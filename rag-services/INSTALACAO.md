# Instalação de homologação no TrueNAS 24.04.2.5

Use dois namespaces próprios. Preserve o Ollama, o Qdrant, a Open WebUI e o
ChromaDB atuais. Os charts de homologação usam imagens importadas por padrão.
Para instalar a partir do GHCR, informe `image.ref` com o digest publicado,
`image.pullPolicy=IfNotPresent` e, quando necessário, `image.pullSecret`.

## Preparar

1. Copie o arquivo `rag-images-0.1.0-amd64.tar.gz` ao NAS e execute
   `gzip -dc rag-images-0.1.0-amd64.tar.gz | sudo k3s ctr -n k8s.io images import --platform linux/amd64 -`.
   Confira as tags `docker.io/library/rag-indexer:0.1.0` e
   `docker.io/library/rag-gateway:0.1.0` em
   `sudo k3s ctr -n k8s.io images list`.
2. Crie os namespaces `ix-rag-indexer` e `ix-rag-gateway` com k3s.
   Provisione `rag-indexer-auth` no primeiro com `QDRANT_API_KEY`.
   Provisione `rag-gateway-auth` no segundo com
   `QDRANT_READ_ONLY_API_KEY` e `GATEWAY_KEYS_JSON`. Passe valores de
   arquivos protegidos com `kubectl create secret generic --from-file=CHAVE=/caminho/seguro`.
   Use permissões de leitura e escrita distintas.
3. Valide leitura por UID 10001 nos datasets de documentos e repositórios,
   e escrita no dataset de estado. Os mounts de documentos e repositórios
   permanecem somente leitura. Use um PVC para estado se ele ainda não tiver
   um dataset dedicado. Não monte a raiz `NAS-AI`.

## Instalar os charts

Use um Helm configurado para o k3s do NAS. A instalação por CLI serve para
homologação e aparece em `helm list`. A publicação no catálogo gerará
os índices usados pelo formulário do TrueNAS.

```sh
helm upgrade --install rag-indexer ./rag-indexer-0.1.0.tgz -n ix-rag-indexer \
  --set storage.knowledgeHostPath=/mnt/SSD/NAS-AI/knowledge \
  --set storage.repositoriesHostPath=/mnt/SSD/NAS-AI/repositories \
  --set storage.stateHostPath=/mnt/SSD/NAS-AI/indexer
helm upgrade --install rag-gateway ./rag-gateway-0.1.0.tgz -n ix-rag-gateway
```

Se o Qdrant usa NetworkPolicy, autorize cada namespace consumidor com
`app.kubernetes.io/name=rag-indexer` e `app.kubernetes.io/name=rag-gateway`
respectivamente. A prontidão de cada workload indica, respectivamente, a
primeira varredura bem-sucedida e o acesso às dependências principais.
Use ClusterIP por padrão. Para conexões de clientes na LAN, prefira um
proxy HTTPS autenticado. NodePort 31800 está disponível para publicação
explícita. A API requer Bearer key também dentro do cluster.

## Homologar

1. Adicione um Markdown de teste em `knowledge`. Aguarde o log de
   indexação, cujo intervalo padrão é de 60 segundos.
2. Consulte `/search` e depois `/v1/chat/completions` com a chave do
   Gateway. Confirme o escopo `knowledge` e o caminho da fonte.
3. Edite o Markdown e verifique a atualização depois da varredura.
   Repita a consulta em uma conversa sem anexos.
4. Na Open WebUI e no OpenCode, preserve as conexões existentes. Crie uma
   conexão OpenAI compatível em `https://<gateway>/v1`, selecione
   `mattioli-infra` e valide citações, streaming e chamadas de ferramentas.
5. Teste a RTX 4090 separadamente antes de ativar `mattioli-reasoning`.
   Confira a indisponibilidade do alias com a estação desligada.

Os testes locais usaram Qdrant 1.21.0 real em contêiner descartável e Ollama
simulado. O teste com embeddings BGE-M3 reais, os clientes e a instalação no
TrueNAS precisam ser executados no NAS. Veja o [README](README.md) para os
campos e os limites de segurança.
