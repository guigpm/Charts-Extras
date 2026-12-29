# Charts-Extras

Código, testes e pipelines de publicação para componentes auxiliares do
[catálogo TrueNAS](https://github.com/guigpm/old-truecharts-catalog).

| Projeto | Conteúdo |
| --- | --- |
| [rag-services](rag-services/README.md) | RAG Indexer e RAG Gateway, Dockerfiles, testes e charts de homologação. |

A CI do RAG roda em pull requests e pushes na `main`. A tag
`rag-services-vX.Y.Z` publica duas imagens GHCR usando a versão
`X.Y.Z` registrada em `rag-services/VERSION`. Confira os digests do
registro antes de promover as imagens e os charts para o catálogo.

## Tags de controle

Cada projeto usa tags anotadas da forma `<projeto>-vX.Y.Z`, por exemplo
`rag-services-v0.1.1`. Primeiro publique a branch com o workflow e
os testes. Em seguida publique a tag. Depois de confirmar o pipeline e
o digest, registre o commit do submódulo e o digest na versão do chart.
Mantenha as tags publicadas para rastrear a origem de cada release.

## Espelho no Harbor

Depois de verificar e publicar o release no GHCR, a CI copia as imagens
`rag-indexer` e `rag-gateway` para `harbor.mattioli.dev.br/rag`, com as mesmas
tags SemVer e digests. O espelho roda em um job próprio e permite repetir a
cópia sem reconstruir as imagens. Os charts usam o GHCR como origem padrão.

Em **Settings → Secrets and variables → Actions** do Charts-Extras, configure
`HARBOR_USERNAME` e `HARBOR_TOKEN` com uma conta robô do projeto `rag` que tenha
permissões de pull e push. O runner precisa acessar o Harbor por HTTPS com
certificado confiável. Em **Actions → Mirror RAG images to Harbor → Run workflow**,
informe uma tag publicada, como `rag-services-v0.1.3`, para copiar uma versão
anterior ou repetir uma cópia. O job confere os digests no destino.

Se as imagens já foram publicadas no GHCR e o job de verificação falhar
antes de criar o release, uma tag anotada `rag-services-verify-vX.Y.Z`
na versão atual do workflow repete a verificação e o registro do release.
A CI exige a tag original anotada e verifica o rótulo de versão das
imagens existentes. A tag de verificação pula o build.

## Anime Organizer

O [Anime Organizer](anime-organizer/README.md) organiza cópias de mídia com
revisão administrativa e exporta Markdown para o RAG Indexer. Releases
usam a tag anotada `anime-organizer-vX.Y.Z` e publicam OCI para amd64.
