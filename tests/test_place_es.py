from app.services.place_es_api import _fmt_date, _parse_atom_feed, _rewrite_url

FEED = '''<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"
      xmlns:cac="urn:dgpe:names:draft:codice:schema:xsd:CommonAggregateComponents-2"
      xmlns:cbc="urn:dgpe:names:draft:codice:schema:xsd:CommonBasicComponents-2"
      xmlns:cac-place-ext="urn:dgpe:names:draft:codice-place-ext:schema:xsd:CommonAggregateComponents-2"
      xmlns:cbc-place-ext="urn:dgpe:names:draft:codice-place-ext:schema:xsd:CommonBasicComponents-2">
  <link rel="next" href="https://contrataciondelestado.es/sindicacion/page2.atom"/>
  <entry>
    <id>https://contrataciondelsectorpublico.gob.es/sindicacion/X/18612570</id>
    <title>Servicio de copias de seguridad</title>
    <link href="https://contrataciondelsectorpublico.gob.es/detalle/18612570"/>
    <updated>2026-03-05T10:00:00.000+01:00</updated>
    <cac-place-ext:ContractFolderStatus>
      <cbc:ContractFolderID>EXP-2026-001</cbc:ContractFolderID>
      <cbc-place-ext:ContractFolderStatusCode>PUB</cbc-place-ext:ContractFolderStatusCode>
      <cac-place-ext:LocatedContractingParty>
        <cac:Party><cac:PartyName><cbc:Name>Ayuntamiento de Sevilla</cbc:Name></cac:PartyName></cac:Party>
      </cac-place-ext:LocatedContractingParty>
      <cac:ProcurementProject>
        <cbc:Name>Servicio de backup y recuperación</cbc:Name>
        <cbc:TypeCode>2</cbc:TypeCode>
        <cac:RequiredCommodityClassification>
          <cbc:ItemClassificationCode>48710000</cbc:ItemClassificationCode>
        </cac:RequiredCommodityClassification>
      </cac:ProcurementProject>
      <cac:TenderingProcess>
        <cac:TenderSubmissionDeadlinePeriod><cbc:EndDate>2026-04-20</cbc:EndDate></cac:TenderSubmissionDeadlinePeriod>
      </cac:TenderingProcess>
    </cac-place-ext:ContractFolderStatus>
  </entry>
  <entry>
    <title>Entrée sans identifiant</title>
  </entry>
</feed>'''.encode()


def test_parse_atom_feed_extracts_entry_and_next_link():
    records, next_url = _parse_atom_feed(FEED)
    assert len(records) == 1  # l'entrée sans <id> est ignorée
    r = records[0]
    assert r['idweb'] == 'PLACE_ES-18612570'
    assert r['country'] == 'ES'
    assert r['objet_marche'] == 'Servicio de backup y recuperación'
    assert r['acheteur_nom'] == 'Ayuntamiento de Sevilla'
    assert r['descripteur_libelle'] == '48710000'
    assert r['type_marche'] == 'Services'
    assert r['datelimitereponse'] == '2026-04-20'
    assert r['reference_boamp'] == 'EXP-2026-001'
    # le domaine legacy du lien <next> est réécrit
    assert 'contrataciondelestado.es' not in next_url
    assert next_url.endswith('/sindicacion/page2.atom')


def test_parse_atom_feed_invalid_xml_returns_empty():
    assert _parse_atom_feed(b'<feed><oops') == ([], '')


def test_fmt_date_variants():
    assert _fmt_date('2026-03-05T10:00:00+01:00') == '2026-03-05'
    assert _fmt_date('05/03/2026') == '2026-03-05'
    assert _fmt_date('') == ''


def test_rewrite_url_replaces_legacy_domain():
    assert 'contrataciondelsectorpublico.gob.es' in _rewrite_url('https://contrataciondelestado.es/a')
