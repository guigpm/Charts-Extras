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
