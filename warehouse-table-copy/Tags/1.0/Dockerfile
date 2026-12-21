FROM countystats/python3:10.2

LABEL maintainer="Daniel Andrus daniel.andrus@alleghenycounty.us"

RUN pip install --no-cache-dir pyodbc==5.2.0

COPY warehouse_table_copy.py /

CMD [ "python", "-u", "warehouse_table_copy.py" ]