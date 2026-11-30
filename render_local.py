import os, glob

env = {}
with open('vm1/.env', 'r', encoding='utf-8') as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1)
            env[k.strip()] = v.strip().strip('"').strip("'")

for tmpl in glob.glob('vm1/config/**/*.tmpl', recursive=True):
    dest = tmpl[:-5]
    with open(tmpl, 'r', encoding='utf-8') as f:
        content = f.read()
    for k, v in env.items():
        content = content.replace('${' + k + '}', v)
    with open(dest, 'w', encoding='utf-8') as f:
        f.write(content)
    print(f'Renderizado: {dest}')

print("Todas las configuraciones fueron renderizadas exitosamente.")
