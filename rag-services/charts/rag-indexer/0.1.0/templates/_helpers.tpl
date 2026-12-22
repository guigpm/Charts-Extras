{{- define "rag.volume" -}}
{{- if .path -}}
{{- if or (not (regexMatch "^/mnt/[^/]+/[^/]+" .path)) (regexMatch "(^|/)[.][.]?(/|$)" .path) }}
{{- fail "Dataset must be an existing path below /mnt/<pool>/" }}
{{- end }}
hostPath:
  path: {{ .path | quote }}
  type: Directory
{{- else }}
persistentVolumeClaim:
  claimName: {{ .claim | quote }}
{{- end }}
{{- end }}
