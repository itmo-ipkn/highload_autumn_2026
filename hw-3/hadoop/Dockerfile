FROM apache/hadoop:3.4.3

# каталоги под именованные volume: пустой volume при первом монтировании
# получает владельца каталога из образа, иначе root и hadoop (uid 1000) не может писать
USER 0
RUN mkdir -p /data/nn /data/dn && chown -R hadoop:users /data
USER 1000

COPY --chown=hadoop:users gen_events.py init.sh /opt/hw3/
COPY --chown=hadoop:users mapreduce/ /opt/hw3/mapreduce/
COPY --chown=hadoop:users scripts/ /opt/hw3/scripts/
ENV PATH="/opt/hw3/scripts:${PATH}"
