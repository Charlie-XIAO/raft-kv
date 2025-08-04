#!/usr/bin/env python3

"""Serve /tmp/porcupine-*.html files over HTTP."""

import fnmatch
import http.server
import io
import os
import socketserver
import time


def size_repr(size):
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if size < 1024.0:
            return f"{size:.1f} {unit}"
        size /= 1024.0
    return f"{size:.1f} TB"


class FilteredHTTPRequestHandler(http.server.SimpleHTTPRequestHandler):
    def list_directory(self, path):
        try:
            directory = os.listdir(path)
        except OSError:
            self.send_error(404, "No permission to list directory")
            return None

        filtered = [
            name for name in directory
            if os.path.isfile(os.path.join(path, name))
            and fnmatch.fnmatch(name, "porcupine-*.html")
        ]
        sorter = lambda name: os.path.getctime(os.path.join(path, name))
        filtered.sort(key=sorter, reverse=True)

        enc = "utf-8"
        html_parts = []
        html_parts.append("<!DOCTYPE html>")
        html_parts.append("<html>")
        html_parts.append("<head>")
        html_parts.append("<meta charset='utf-8'>")
        html_parts.append("<title>Porcupine</title>")
        html_parts.append("""
        <style>
            body { 
                font-family: Arial, sans-serif;
                margin: 40px;
                background-color: #222222;
                color: #e0e0e0;
            }
            table {
                border-collapse: collapse;
                width: 100%;
            }
            th, td {
                text-align: left;
                padding: 8px;
                border: 1px solid #333;
            }
            tr:nth-child(odd) {
                background-color: #1e1e1e;
            }
            th {
                background-color: #333;
                color: #ffffff;
            }
            a {
                text-decoration: none;
                color: #80cbc4;
            }
            a:hover {
                text-decoration: underline;
            }
        </style>
        """)
        html_parts.append("</head>")
        html_parts.append("<body>")
        html_parts.append("<h2>Porcupine</h2>")
        html_parts.append("<hr>")
        html_parts.append("<table>")
        html_parts.append(
            "<tr><th>File Name</th><th>Last Modified</th><th>Size</th></tr>"
        )
        
        for name in filtered:
            filepath = os.path.join(path, name)
            mod_time = os.path.getmtime(filepath)
            fmt_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(mod_time))
            file_size = os.path.getsize(filepath)
            fmt_size = size_repr(file_size)
            html_parts.append(
                f'<tr><td><a href="{name}">{name}</a></td>'
                f"<td>{fmt_time}</td>"
                f"<td>{fmt_size}</td></tr>"
            )

        html_parts.append("</table>")
        html_parts.append("<hr>")
        html_parts.append("</body>")
        html_parts.append("</html>")
        encoded = "\n".join(html_parts).encode(enc, "surrogateescape")

        self.send_response(200)
        self.send_header("Content-type", f"text/html; charset={enc}")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        return io.BytesIO(encoded)

    def send_head(self):
        path = self.translate_path(self.path)
        if (
            os.path.isfile(path)
            and fnmatch.fnmatch(os.path.basename(path), "porcupine-*.html")
        ):
            try:
                with open(path, "rb") as f:
                    content = f.read()
            except OSError:
                self.send_error(404, "File not found")
                return None
            
            try:
                decoded = content.decode("utf-8")
            except UnicodeDecodeError:
                return super().send_head()
            
            dark_filter = """
            html {
                background-color: white;
                filter: invert(85%) hue-rotate(180deg);
            }
            .tooltip {
                font-family: monospace;
                display: block !important;
            }
            """
            if "</head>" in decoded:
                decoded = decoded.replace(
                    "</head>", f"<style>{dark_filter}</style></head>", 1
                )
            else:
                decoded = f"<style>{dark_filter}</style>" + decoded

            encoded = decoded.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            return io.BytesIO(encoded)

        return super().send_head()


def main():
    directory, port = "/tmp", 8080
    os.chdir(directory)

    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("", port), FilteredHTTPRequestHandler) as httpd:
        print(f"Serving {directory} at http://0.0.0.0:{port}/")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\nServer interrupted and is shutting down.")


if __name__ == "__main__":
    main()
