import pydantic
import pymarc
import pytest
import pathlib

from unittest.mock import MagicMock

from libsys_airflow.plugins.data_exports.marc.transforms import (
    add_holdings_items_to_marc_files,
    change_leader_for_deletes,
    leader_for_deletes,
    clean_and_serialize_marc_files,
    marc_clean_serialize,
    zip_marc_file,
)

from libsys_airflow.plugins.data_exports.marc import transformer as marc_transformer


class MockCursor(pydantic.BaseModel):
    uuid: str = ''
    holding_id: str = ''

    def fetchall(self):
        if len(self.uuid) > 0:
            mock_result = mock_sql_query_result(self.uuid)
        else:
            mock_result = mock_sql_query_result(self.holding_id)

        # Resets variables for next call
        self.uuid = ''
        self.holding_id = ''

        return mock_result

    def execute(self, sql_stmt, param):
        """
        Specify whether the uuid is for the instance holding sql query
        in order to mock the correct statement:
        """
        if param in [
            ('5face3a3-9804-5034-aa02-1eb5db0c191c',),
            ('e1797b62-a8b1-5f3d-8e85-934d58bd9395',),
            ('c77d294c-4d83-4fe0-87b1-f94a845c0d49',),
        ]:
            self.uuid = param
        if param in [
            ('10be3fec-48ea-5099-9d5f-ab4875c62481',),
            ('3bb4a439-842e-5c8d-b86c-eaad46b6a316',),
            ('194f153f-3f76-5383-b18c-18d67dc5ffa8',),
        ]:
            self.holding_id = param


class MockConnection(pydantic.BaseModel):

    def cursor(self):
        return MockCursor()


class MockPool(pydantic.BaseModel):
    connection: MockConnection = MockConnection()

    def pool(self):
        return self

    def getconn(self):
        return self.connection

    def putconn(self, connection):
        return None


holdings_multiple_items = [
    (
        {
            'id': '3bb4a439-842e-5c8d-b86c-eaad46b6a316',
            'instanceId': 'e1797b62-a8b1-5f3d-8e85-934d58bd9395',
            'holdingsTypeId': '996f93e2-5b5e-4cf2-9168-33ced1f95eed',
            'permanentLocationId': 'a8676073-7520-4f26-8573-55976301ab5d',
            'effectiveLocationId': 'a8676073-7520-4f26-8573-55976301ab5d',
            'callNumberTypeId': '95467209-6d7b-468b-94df-0f5d7ad2747d',
            'callNumber': 'TA357.5 .T87 F74',
        },
    ),
]

holdings_no_items = [
    (
        {
            'id': '194f153f-3f76-5383-b18c-18d67dc5ffa8',
            'instanceId': 'c77d294c-4d83-4fe0-87b1-f94a845c0d49',
            'holdingsTypeId': '996f93e2-5b5e-4cf2-9168-33ced1f95eed',
            'callNumberTypeId': '054d460d-d6b9-4469-9e37-7a78a2266655',
            'callNumber': "QA 124378",
            'permanentLocationId': 'b0a1a8c3-cc9a-487c-a2ed-308fc3a49a91',
        },
    ),
    (
        {
            'id': '9d69696b-b84e-4caa-bcdc-d517a8e242d9',
            'instanceId': 'c77d294c-4d83-4fe0-87b1-f94a845c0d49',
            'holdingsTypeId': '996f93e2-5b5e-4cf2-9168-33ced1f95eed',
            'callNumberTypeId': '054d460d-d6b9-4469-9e37-7a78a2266655',
            'callNumber': "QA 124378 C 2",
            'permanentLocationId': 'b0a1a8c3-cc9a-487c-a2ed-308fc3a49a91',
            'discoverySuppress': 'true',
        },
    ),
]


multiple_items = [
    (
        {
            'id': 'f34165a0-c41f-59fb-b5a4-f95018303259',
            'materialTypeId': 'd934e614-215d-4667-b231-aed97887f289',
            'numberOfPieces': '1',
            'enumeration': 'V.17 1983',
            'effectiveLocationId': 'bffa197c-a6db-446c-96f7-e1fd37a8842e',
        },
    ),
    (
        {
            'id': 'f341a6dd-2c08-575b-9511-8677fc0229b5',
            'materialTypeId': 'd934e614-215d-4667-b231-aed97887f289',
            'enumeration': 'eV.17 1983',
            'effectiveLocationId': 'b0a1a8c3-cc9a-487c-a2ed-308fc3a49a91',
        },
    ),
    (
        {
            'id': '94d81a9d-a9bb-4f2c-b5d7-e574f811f6bd',
            'materialTypeId': 'd934e614-215d-4667-b231-aed97887f289',
            'enumeration': 'eV.18 1993',
            'effectiveLocationId': 'b0a1a8c3-cc9a-487c-a2ed-308fc3a49a91',
            'discoverySuppress': 'true',
        },
    ),
]

single_holdings = [
    (
        {
            'id': '10be3fec-48ea-5099-9d5f-ab4875c62481',
            'holdingsTypeId': '03c9c400-b9e3-4a07-ac0e-05ab470233ed',
            'instanceId': '5face3a3-9804-5034-aa02-1eb5db0c191c',
            'permanentLocationId': 'a8676073-7520-4f26-8573-55976301ab5d',
            'effectiveLocationId': 'a8676073-7520-4f26-8573-55976301ab5d',
            'callNumberTypeId': '95467209-6d7b-468b-94df-0f5d7ad2747d',
            'callNumber': 'PQ8098.3.E4 A7',
            'sourceId': 'f32d531e-df79-46b3-8932-cdd35f7a2264',
            "illPolicyId": "9e49924b-f649-4b36-ab57-e66e639a9b0e",
        },
    ),
]


single_item = [
    (
        {
            'id': '3251f045-f80c-5c0d-8774-a75af8a6f01c',
            'materialTypeId': '1a54b431-2e4f-452d-9cae-9cee66c9a892',
            'numberOfPieces': '1',
            'enumeration': '1989',
            'effectiveLocationId': 'a8676073-7520-4f26-8573-55976301ab5d',
            'barcode': '36105029044444',
        },
    ),
]


def mock_sql_query_result(*args):
    # Holdings
    result = [
        ({},),
    ]
    tuple = args[0][0]
    if tuple.endswith("a75a9e59-8e9a-55cd-8414-f71c1194493b"):
        result = {"permanentLocationId": "148e598c-bb58-4e6d-b313-4933e6a4534c"}
    if tuple.endswith("2aa4c0b3-4db6-5c71-a4e2-7fdc672b6b94"):
        result = {"permanentLocationId": "0edeef57-074a-4f07-aee2-9f09d55e65c3"}
    if tuple.endswith("5face3a3-9804-5034-aa02-1eb5db0c191c"):
        result = single_holdings
    if tuple.endswith("8b373183-2b6f-5a6b-82ab-5f4e6e70d0f8"):
        result = {"permanentLocationId": "c9cef3c6-5874-4bae-b90b-2e1d1f4674db"}
    if tuple.endswith("8e9eb01b-1249-5ef8-b9ea-e16496ca64cc"):
        result = {"permanentLocationId": "46eb9191-1f6f-44ba-a67c-610f868dd429"}
    if tuple.endswith("e1797b62-a8b1-5f3d-8e85-934d58bd9395"):
        result = holdings_multiple_items
    if tuple.endswith("c77d294c-4d83-4fe0-87b1-f94a845c0d49"):
        result = holdings_no_items
    # Items
    if tuple.endswith("10be3fec-48ea-5099-9d5f-ab4875c62481"):
        result = single_item
    if tuple.endswith("3bb4a439-842e-5c8d-b86c-eaad46b6a316"):
        result = multiple_items

    return result


@pytest.fixture
def mock_folio_client():
    mock_call_number_types = [
        {
            'id': '95467209-6d7b-468b-94df-0f5d7ad2747d',
            'name': 'Library of Congress classification',
        },
        {
            'id': '054d460d-d6b9-4469-9e37-7a78a2266655',
            'name': 'National Library of Medicine classification',
        },
    ]
    mock_holdings_types = [
        {
            'id': '996f93e2-5b5e-4cf2-9168-33ced1f95eed',
            'name': 'Electronic',
        },
        {'id': '03c9c400-b9e3-4a07-ac0e-05ab470233ed', 'name': 'Monograph'},
    ]
    mock_locations = [
        {
            'id': 'bffa197c-a6db-446c-96f7-e1fd37a8842e',
            'name': 'Business Newspaper Stacks',
            'code': 'BUS-NEWS-STKS',
            "campusId": "b89563c5-cb66-4de7-b63c-ca4d82e9d856",
            'libraryId': 'f5c58187-3db6-4bda-b1bf-e5f0717e2149',
        },
        {
            'id': 'a8676073-7520-4f26-8573-55976301ab5d',
            'name': 'Green Flat Folios',
            'code': 'GRE-FOLIO-FLAT',
            "campusId": "c365047a-51f2-45ce-8601-e421ca3615c5",
            'libraryId': 'f6b5519e-88d9-413e-924d-9ed96255f72e',
        },
        {
            'id': 'b0a1a8c3-cc9a-487c-a2ed-308fc3a49a91',
            'name': 'SUL Electronic',
            'code': 'SUL-ELECTRONIC',
            "campusId": "c365047a-51f2-45ce-8601-e421ca3615c5",
            'libraryId': 'c1a86906-ced0-46cb-8f5b-8cef542bdd00',
        },
    ]
    mock_lookups = {
        "mtypes": [
            {"id": "d934e614-215d-4667-b231-aed97887f289", "name": "periodical"},
            {"id": "1a54b431-2e4f-452d-9cae-9cee66c9a892", "name": "book"},
        ],
        "loccamps": [
            {"id": "c365047a-51f2-45ce-8601-e421ca3615c5", "code": "SUL"},
        ],
        "illPolicies": [
            {
                "id": "9e49924b-f649-4b36-ab57-e66e639a9b0e",
                "name": "Limited lending policy",
            },
        ],
    }

    mock_client = MagicMock()
    mock_client.call_number_types = mock_call_number_types
    mock_client.holdings_types = mock_holdings_types
    mock_client.locations = mock_locations
    mock_client.folio_get = lambda *args: mock_lookups
    return mock_client


@pytest.fixture(params=["pod", "vendor"])
def mock_marc_dir(tmp_path, request):
    airflow = tmp_path / "airflow"
    vendor = request.param
    vendor_dir = airflow / f"data-export-files/{vendor}/"
    marc_dir = vendor_dir / "marc-files" / "updates"
    marc_dir.mkdir(parents=True, exist_ok=True)

    return marc_dir


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_skip_record_no_999i(mocker, mock_marc_dir, mock_folio_client):
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    record = pymarc.Record()
    record.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='not a uuid!'),
            ],
        ),
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='h', value='some other value'),
            ],
        ),
    )

    marc_file = mock_marc_dir / "20240514.mrc"

    with marc_file.open('wb+') as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    transformer = marc_transformer.Transformer(connection=MockPool().getconn())
    transformer.add_holdings_items(str(marc_file), full_dump=False)

    with marc_file.open('rb') as fo:
        mod_marc_records = [r for r in pymarc.MARCReader(fo)]

    assert len(mod_marc_records) == 0


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_add_holdings_items_single_950(mocker, mock_marc_dir, mock_folio_client):

    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    record = pymarc.Record()
    record.leader = pymarc.Leader("00475cas a2200169 i 4500")
    record.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='not a uuid!'),
                pymarc.Subfield(code='i', value='5face3a3-9804-5034-aa02-1eb5db0c191c'),
            ],
        )
    )

    marc_file = mock_marc_dir / "20240228.mrc"

    with marc_file.open('wb+') as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    transformer = marc_transformer.Transformer(connection=MockPool().getconn())
    transformer.add_holdings_items(str(marc_file), full_dump=False)

    with marc_file.open('rb') as fo:
        mod_marc_records = [r for r in pymarc.MARCReader(fo)]

    field_950s = mod_marc_records[0].get_fields('950')
    field_999s = mod_marc_records[0].get_fields('999')

    assert len(field_950s) == 1
    assert len(field_999s) == 1
    assert field_950s[0].get_subfields('a')[0] == 'PQ8098.3.E4 A7 1989'
    assert field_950s[0].get_subfields('e')[0] == 'GRE-FOLIO-FLAT'
    assert field_950s[0].get_subfields('h')[0] == 'Monograph'
    assert field_950s[0].get_subfields('i')[0] == '36105029044444'
    assert field_950s[0].get_subfields('j')[0] == '1'
    assert field_950s[0].get_subfields('l')[0] == 'GRE-FOLIO-FLAT'
    assert field_950s[0].get_subfields('t')[0] == 'book'
    assert field_950s[0].get_subfields('w')[0].startswith("Library of Congress")
    assert field_950s[0].get_subfields('r')[0] == 'Limited lending policy'


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_add_holdings_items_multiple_950(mocker, mock_marc_dir, mock_folio_client):
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    record = pymarc.Record()
    record.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='e1797b62-a8b1-5f3d-8e85-934d58bd9395')
            ],
        )
    )

    marc_file = mock_marc_dir / "2024022911.mrc"

    with marc_file.open('wb+') as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    transformer = marc_transformer.Transformer(connection=MockPool().getconn())
    transformer.add_holdings_items(str(marc_file), full_dump=False)

    with marc_file.open('rb') as fo:
        mod_marc_records = [r for r in pymarc.MARCReader(fo)]

    field_950s = mod_marc_records[0].get_fields('950')
    field_999s = mod_marc_records[0].get_fields('999')

    assert len(field_999s) == 1
    assert len(field_950s) == 2
    assert field_950s[0].get_subfields('a')[0] == "TA357.5 .T87 F74 V.17 1983"
    assert field_950s[1].get_subfields('a')[0] == "TA357.5 .T87 F74 eV.17 1983"
    assert field_950s[0].get_subfields('e')[0] == "BUS-NEWS-STKS"
    assert field_950s[1].get_subfields('e')[0] == "SUL-ELECTRONIC"
    # Both Items have the same Holding so subfield l should be the same
    assert field_950s[0].get_subfields('l') == field_950s[1].get_subfields('l')


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_add_holdings_items_no_items(mocker, mock_marc_dir, mock_folio_client):
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    record = pymarc.Record()

    record.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='c77d294c-4d83-4fe0-87b1-f94a845c0d49')
            ],
        )
    )

    marc_file = mock_marc_dir / "2024022914.mrc"

    with marc_file.open("wb+") as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    transformer = marc_transformer.Transformer(connection=MockPool().getconn())
    transformer.add_holdings_items(str(marc_file), full_dump=False)

    with marc_file.open('rb') as fo:
        mod_marc_records = [r for r in pymarc.MARCReader(fo)]

    print(mod_marc_records)
    field_950s = mod_marc_records[0].get_fields('950')
    field_999s = mod_marc_records[0].get_fields('999')

    assert len(field_950s) == 1
    assert len(field_999s) == 1
    # Item specific subfields are not present
    assert field_950s[0].get_subfields('e', 'j', 't') == []
    assert field_950s[0].get_subfields('a')[0] == "QA 124378"


@pytest.mark.parametrize("mock_marc_dir", ["full-dump"], indirect=True)
def test_full_dump_oversized_record_xml(mocker, mock_marc_dir, mock_folio_client):
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.S3Path', pathlib.Path
    )
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transforms.S3Path', pathlib.Path
    )

    oversized = pymarc.Record()
    oversized.add_field(pymarc.Field(tag='001', data='a486841'))
    for i in range(150):
        oversized.add_field(
            pymarc.Field(
                tag='505',
                indicators=['0', ' '],
                subfields=[pymarc.Subfield(code='a', value=f"{i} " + "x" * 1000)],
            )
        )
    oversized.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='5face3a3-9804-5034-aa02-1eb5db0c191c')
            ],
        )
    )
    assert len(oversized.as_marc()) > 99999

    following = pymarc.Record()
    following.add_field(
        pymarc.Field(tag='001', data='a487849'),
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='c77d294c-4d83-4fe0-87b1-f94a845c0d49')
            ],
        ),
    )

    marc_file = mock_marc_dir / "3900000_3905000.xml"
    with marc_file.open("wb") as fo:
        xml_writer = pymarc.XMLWriter(fo)
        xml_writer.write(oversized)
        xml_writer.write(following)
        xml_writer.close()

    transformer = marc_transformer.Transformer(connection=MockPool().getconn())
    transformer.add_holdings_items(str(marc_file), full_dump=True)
    marc_clean_serialize(str(marc_file), full_dump=True, exclude_tags=True)

    with marc_file.open('rb') as fo:
        mod_marc_records = pymarc.parse_xml_to_array(fo)

    assert [r['001'].value() for r in mod_marc_records] == ['a486841', 'a487849']
    assert len(mod_marc_records[0].get_fields('505')) == 150
    assert len(mod_marc_records[0].get_fields('950')) == 1
    assert len(mod_marc_records[1].get_fields('950')) == 1
    assert not (mock_marc_dir / "3900000_3905000.mrc").exists()


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_clean_and_serialize_marc_files(mock_marc_dir, caplog):
    marc_file = mock_marc_dir / "20240228.mrc"
    marc_file.touch()
    marc_file_list = {
        "updates": [str(marc_file)],
        "not_found": ["7b7b8be7-d949-4908-9d6f-358ad507738c"],
    }
    clean_and_serialize_marc_files(marc_file_list)
    assert (
        f"Removed MARC fields and serialized records for 'updates' files: {marc_file}"
        in caplog.text
    )


def setup_marc_file_for_clean_serialize(mock_marc_dir):
    record = pymarc.Record()
    record.add_field(
        pymarc.Field(
            tag='245',
            indicators=[' ', ' '],
            subfields=[pymarc.Subfield(code='a', value='A Short Title')],
        ),
        pymarc.Field(
            tag="598",
            indicators=[' ', '1'],
            subfields=[pymarc.Subfield(code='a', value='a30')],
        ),
        pymarc.Field(
            tag="699",
            indicators=['0', '4'],
            subfields=[pymarc.Subfield(code='a', value='see90 8')],
        ),
        pymarc.Field(
            tag="699",
            indicators=['0', '4'],
            subfields=[pymarc.Subfield(code='a', value='see90 9')],
        ),
    )

    marc_file = mock_marc_dir / "20240228.mrc"

    with marc_file.open("wb+") as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    return marc_file


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_marc_clean_serialize(mock_marc_dir):

    marc_file = setup_marc_file_for_clean_serialize(mock_marc_dir)

    marc_clean_serialize(str(marc_file.absolute()), full_dump=False, exclude_tags=True)

    with marc_file.open('rb') as fo:
        marc_reader = pymarc.MARCReader(fo)
        modified_marc_record = next(marc_reader)

    assert len(modified_marc_record.fields) == 1

    current_fields = [field.tag for field in modified_marc_record.fields]

    assert "598" not in current_fields
    assert "699" not in current_fields

    xml_file = mock_marc_dir / "20240228.xml"

    assert pathlib.Path(xml_file).stat().st_size > 0


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_marc_clean_serialize_invalid_xml_chars(mock_marc_dir):
    record = pymarc.Record()
    record.add_field(
        pymarc.Field(tag='001', data='a123'),
        pymarc.Field(
            tag='245',
            indicators=[' ', ' '],
            subfields=[pymarc.Subfield(code='a', value='A Title\x0b')],
        ),
    )
    marc_file = mock_marc_dir / "20240228.mrc"
    with marc_file.open("wb+") as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    marc_clean_serialize(str(marc_file.absolute()), full_dump=False, exclude_tags=True)

    with (mock_marc_dir / "20240228.xml").open("rb") as fo:
        xml_records = pymarc.parse_xml_to_array(fo)

    assert len(xml_records) == 1
    assert xml_records[0]['245']['a'] == 'A Title'


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_marc_no_clean_serialize(mock_marc_dir):

    marc_file = setup_marc_file_for_clean_serialize(mock_marc_dir)

    marc_clean_serialize(str(marc_file.absolute()), full_dump=False, exclude_tags=False)

    with marc_file.open('rb') as fo:
        marc_reader = pymarc.MARCReader(fo)
        modified_marc_record = next(marc_reader)

    current_fields = [field.tag for field in modified_marc_record.fields]

    assert "598" in current_fields
    assert "699" in current_fields

    xml_file = mock_marc_dir / "20240228.xml"

    assert pathlib.Path(xml_file).stat().st_size > 0


@pytest.mark.parametrize("mock_marc_dir", ["vendor"], indirect=True)
def test_change_leader(mock_marc_dir):
    marc_file = mock_marc_dir / "20240509.mrc"

    record = pymarc.Record()
    record.add_field(
        pymarc.Field(
            tag='245',
            indicators=[' ', ' '],
            subfields=[pymarc.Subfield(code='a', value='A Short Title')],
        ),
    )
    assert not record.leader[5] == 'd'

    with marc_file.open("wb+") as fo:
        marc_writer = pymarc.MARCWriter(fo)
        marc_writer.write(record)

    leader_for_deletes(str(marc_file.absolute()), full_dump=False)

    with marc_file.open('rb') as fo:
        marc_reader = pymarc.MARCReader(fo)
        modified_marc_record = next(marc_reader)

    assert modified_marc_record.leader[5] == 'd'


@pytest.mark.parametrize("mock_marc_dir", ["pod"], indirect=True)
def test_change_leader_xml(mock_marc_dir):
    marc_file = mock_marc_dir / "20240509.xml"

    record = pymarc.Record()
    record.add_field(
        pymarc.Field(tag='001', data='a123'),
        pymarc.Field(
            tag='245',
            indicators=[' ', ' '],
            subfields=[pymarc.Subfield(code='a', value='A Title')],
        ),
    )

    with marc_file.open("wb") as fo:
        xml_writer = pymarc.XMLWriter(fo)
        xml_writer.write(record)
        xml_writer.close()

    # .xml suffix alone selects MARC-XML; no format flag is passed
    change_leader_for_deletes({"deletes": [str(marc_file)]})

    with marc_file.open('rb') as fo:
        modified_marc_records = pymarc.parse_xml_to_array(fo)

    assert modified_marc_records[0].leader[5] == 'd'
    assert modified_marc_records[0]['001'].value() == 'a123'
    assert modified_marc_records[0]['245']['a'] == 'A Title'


@pytest.mark.parametrize("mock_marc_dir", ["pod"], indirect=True)
def test_vendor_oversized_record_xml(mocker, mock_marc_dir, mock_folio_client):
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transformer.folio_client',
        return_value=mock_folio_client,
    )
    mock_pool = MagicMock()
    mock_pool.pool.return_value.getconn.return_value = MockConnection()
    mocker.patch(
        'libsys_airflow.plugins.data_exports.marc.transforms.SQLPool',
        return_value=mock_pool,
    )

    oversized = pymarc.Record()
    oversized.add_field(pymarc.Field(tag='001', data='a486841'))
    for i in range(150):
        oversized.add_field(
            pymarc.Field(
                tag='505',
                indicators=['0', ' '],
                subfields=[pymarc.Subfield(code='a', value=f"{i} " + "x" * 1000)],
            )
        )
    oversized.add_field(
        pymarc.Field(
            tag='999',
            indicators=['f', 'f'],
            subfields=[
                pymarc.Subfield(code='i', value='5face3a3-9804-5034-aa02-1eb5db0c191c')
            ],
        )
    )
    assert len(oversized.as_marc()) > 99999

    marc_file = mock_marc_dir / "202402271159.xml"
    with marc_file.open("wb") as fo:
        xml_writer = pymarc.XMLWriter(fo)
        xml_writer.write(oversized)
        xml_writer.close()

    marc_file_list = {
        "new": [],
        "updates": [str(marc_file)],
        "deletes": [],
        "not_found": [],
        "oversized": [{"hrid": "a1", "uuid": "uuid-1"}],
    }
    add_holdings_items_to_marc_files(marc_file_list, full_dump=False)
    clean_and_serialize_marc_files(marc_file_list)

    with marc_file.open('rb') as fo:
        mod_marc_records = pymarc.parse_xml_to_array(fo)

    assert len(mod_marc_records) == 1
    assert len(mod_marc_records[0].get_fields('505')) == 150
    assert len(mod_marc_records[0].get_fields('950')) == 1
    assert not (mock_marc_dir / "202402271159.mrc").exists()


@pytest.mark.parametrize("mock_marc_dir", ["pod"], indirect=True)
def test_zip_marc_file(mock_marc_dir):
    marc_file = mock_marc_dir / "20240509.xml"

    raw_xml = """<?xml version="1.0" encoding="UTF-8"?><collection xmlns="http://www.loc.gov/MARC21/slim">"""

    for i in range(20):
        raw_xml += f"""<record>
        <leader>00092cas a2200037 i 4500</leader>
          <datafield ind1="f" ind2="f" tag="950">
           <subfield code="i">not a uuid for {i}!</subfield>
           <subfield code="i">5face3a3-9804-5034-aa02-1eb5db0c191c</subfield>
          </datafield>
        </record>"""

    marc_file.write_text(raw_xml)

    assert marc_file.stat()[6] == 5819

    zip_marc_file(str(marc_file), vendor="pod", full_dump=False)

    marc_zip_file = mock_marc_dir / "20240509.xml.gz"

    assert marc_zip_file.stat()[6] == 336
    assert marc_file.exists() is False


@pytest.mark.parametrize("mock_marc_dir", ["full-dump"], indirect=True)
def test_zip_marc_files_not_pod(mock_marc_dir):
    marc_file = mock_marc_dir / "20240509.xml"

    marc_file.touch()

    zip_marc_file(str(marc_file), vendor="full-dump", full_dump=True)

    marc_zip_file = mock_marc_dir / "20240509.gz"

    assert marc_file.exists()
    assert marc_zip_file.exists() is False
