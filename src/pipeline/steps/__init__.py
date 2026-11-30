"""Processing steps: each reads an input file as a stream and writes an output file as a stream.

Steps know nothing about the database, the queue or the API. The worker's executor owns all
persistence; a step is "file in, file out, result metadata back".
"""
