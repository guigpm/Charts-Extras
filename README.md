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
