import subprocess
import sys

def hdfs_put(local_path, hdfs_path):
    """Sube un archivo local a HDFS en el contenedor, usando un bind-mount /shared."""
    # Copia el archivo en un directorio compartido con el contenedor
    import os
    shared_host = os.path.abspath("shared")
    if not os.path.isdir(shared_host):
        os.makedirs(shared_host)
    import shutil
    shutil.copy2(local_path, os.path.join(shared_host, os.path.basename(local_path)))
    # Ejecuta el comando HDFS desde el contenedor, leyendo el archivo desde /shared (vía bind-mount)
    args = [
        "podman", "exec", "hadoop",
        "hdfs", "dfs", "-put", f"/shared/{os.path.basename(local_path)}", hdfs_path
    ]
    subprocess.check_call(args)

def hdfs_cat(hdfs_path):
    """Lee y muestra el contenido de un archivo en HDFS desde el contenedor."""
    args = [
        "podman", "exec", "hadoop",
        "hdfs", "dfs", "-cat", hdfs_path
    ]
    completed = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8")
    if completed.returncode != 0:
        print(completed.stderr, file=sys.stderr)
        sys.exit(completed.returncode)
    print(completed.stdout)

def main():
    local_file = "demo-hadoop.txt"
    hdfs_file = "/demo-hadoop.txt"
    # Escritura: crea archivo local y lo sube a HDFS
    with open(local_file, "w") as f:
        f.write("¡Hola Hadoop desde Python!\n")
    print(f"Archivo local '{local_file}' creado.")
    hdfs_put(local_file, hdfs_file)
    print(f"Archivo subido a HDFS como '{hdfs_file}'")
    # Lectura: lee el archivo desde HDFS
    print("Contenido leído de HDFS:")
    hdfs_cat(hdfs_file)

if __name__ == "__main__":
    main()
