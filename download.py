#!/usr/bin/env python3
"""Download and verify one OpenSearch-VL Parquet file using the Python standard library."""
import argparse
import hashlib
import http.client
import os
from pathlib import Path
import shutil
import sys
import time
import urllib.request

BASE = "https://github.com/Michael-Salon/Relax_opensource_data/releases/download/opensearch-vl-k31-v1/"
FILE = "OpenSearch-VL-K31-train-00000-of-00001_converted_noextract.parquet"
SIZE = 9994581265
SHA = "bc0643cb5c8449caead46be535c18bd3ce5884ce445f9d5ae1cd0289271a5a82"
PARTS = [
    ("train.parquet.part001", 102760448, "2e53e4c999298d646b2924e62d57985c96ae154271211f370d5ba49606bfc78e"),
    ("train.parquet.part002", 102760448, "744133000681f5c6c935ac4a4fb0337f8b7063b5f7b48b3e5e01aa239cd2db56"),
    ("train.parquet.part003", 102760448, "d7281e759bd8030b55a67ee388d729d63e19204735f00010dd0ad3e2135e1042"),
    ("train.parquet.part004", 102760448, "c13b557a0d7debec7509c9a504ee2932e7e0ededd32745ca3a127b1db59d927c"),
    ("train.parquet.part005", 102760448, "e95e2143d74723e3eebaa5fd07cc0539ddd16c11b598fbf85aeac39ea2501f11"),
    ("train.parquet.part006", 102760448, "2c1b214d08462b746e85c544eff527580a559dd474b51482ff3e6a15faec69dd"),
    ("train.parquet.part007", 102760448, "44831e2e25bc21684bc121321056d8c2f0a70f97c31b21a569109be003d36f08"),
    ("train.parquet.part008", 102760448, "cd3f515759973d56cb55244504a4c7984353155ff534410ae4005c8d2489268e"),
    ("train.parquet.part009", 102760448, "b25f227c87c6e2129093a82159fd7d04a47891276b14795adaebf4cd0a3a1915"),
    ("train.parquet.part010", 102760448, "895fd7348f0a619fd8787be7a2b1150001f43f27799c93f180712754307d36c4"),
    ("train.parquet.part011", 102760448, "93e8b27f83d5e7e8e6c95e0292ddc2b0148a56279a329e8f8dc460aed46732b3"),
    ("train.parquet.part012", 102760448, "b2aa39d4e41b27ed297e6f7ff0723802c7a0e59de4fc860f4344619882069528"),
    ("train.parquet.part013", 102760448, "4f462deebda0fcf6e6c45aa2eb0fde1f3b4016ee444dbcd18738f14e39c3e52c"),
    ("train.parquet.part014", 102760448, "defc47b4ee36b30afc22cb55e871a545c55c186f67ed880a79acad076a0ca486"),
    ("train.parquet.part015", 102760448, "85aa0ce64f20889832cb3d25c621b403fc6bc1938d193fa7b0867588f31582bf"),
    ("train.parquet.part016", 102760448, "40a0c9b0ebadfca29a5c20d7249df9e3f4cc6b4040d702ffc0932a15b3797576"),
    ("train.parquet.part017", 102760448, "6c7de4e4b5e25711d5bc374d97200fd5b96cab17ef68f74150968f8bfb1f7dab"),
    ("train.parquet.part018", 102760448, "4e208de6e4ad2fec53861bdc0bb865e2f21f29738768484e3206f27c9d9d7468"),
    ("train.parquet.part019", 102760448, "107e27f6ef8737b16e16269e57d33e2ae1926228e55647c10a1625e231cc4ae6"),
    ("train.parquet.part020", 102760448, "60162e3612a2bd65a83c4f7853b6428ebf0e7e91cd46ba7f43ef8b8a8bed4cd1"),
    ("train.parquet.part021", 102760448, "9b370b233e08b666eee88a10a2c132a9c9584aecccd3030eebf88c302b6ff0b7"),
    ("train.parquet.part022", 102760448, "04c92c731f003e1b0a98d5d1e98aadca1bf9ec961de68676da46545def8a8a3d"),
    ("train.parquet.part023", 102760448, "e435958258702ef7717c79984b6bb46480eecccc21620cf71750a3e0909aa5a7"),
    ("train.parquet.part024", 102760448, "8d2e957abb623e39e92d6d0d8cd2d9230a04dd24515a2ac5b2b2e6f40144a565"),
    ("train.parquet.part025", 102760448, "9d64d2de6f842fe6c76beba6e597481f11608d72d5fcb955791af8c39997b10c"),
    ("train.parquet.part026", 102760448, "28db397b3f70c42e99a75762bc709487ff35a2c1e5e4bece2088cdf6737ae466"),
    ("train.parquet.part027", 102760448, "49338eb4d2f52f7b9ddc6527c5b45d108571e554b7fe3997ba8fb3620a614361"),
    ("train.parquet.part028", 102760448, "5c76bd8cefb795da9bf0030250fe02577d16232b48c9db6ecf40624a2e40eea6"),
    ("train.parquet.part029", 102760448, "5fce3f0d8fb6a8523f1d6ec7ce5211f29d677c232b2718b9e764376ee78adda4"),
    ("train.parquet.part030", 102760448, "e60ed6886b6274a1067e18fc6b023161f61f956e4198b7da9f94733b67b8f3df"),
    ("train.parquet.part031", 102760448, "3ac8c35d970f5b619459ad2c18bbc7c200692b344c787384e40276d9d190e669"),
    ("train.parquet.part032", 102760448, "9d0ed565a5c871dab91b28986321728d5fd7f732b4eda1692030574e5f2bba17"),
    ("train.parquet.part033", 102760448, "d423a45c794ad1a88aec13aa579f1189f875d58b577e3e8bd67f8b3d1fee0995"),
    ("train.parquet.part034", 102760448, "1b98b9804c69f5683fe0c1cf00a13225f7a0f3659d0681db934324f10271db4d"),
    ("train.parquet.part035", 102760448, "94b1d65a3a6ea86107fb77f92515572402dfc73a9cc5869c06367fb1811e015f"),
    ("train.parquet.part036", 102760448, "64e53d289e544bdbf6d5163a766bcdeda9267c28e2fbc0beeaf31384ebda7968"),
    ("train.parquet.part037", 102760448, "ef404e8b1a4d21b41dddb4236897c2812202cb403a934084ee382498bcb3d133"),
    ("train.parquet.part038", 102760448, "e7152cb9d12f7af8b0ed9c6f01e37519b8bc2b549dd5f66f731b615ba92acaa0"),
    ("train.parquet.part039", 102760448, "068b3f29147c4be1a6652716244fa2435d512c63e444cea4c71c6082990064e6"),
    ("train.parquet.part040", 102760448, "a0e0fd6638346da644b04e7ae00c931b030aeeefe06999cc4b36e422b9d66f2e"),
    ("train.parquet.part041", 102760448, "dbba9171923d9891db7dcb5604a116219103cf181ff2477d24b8c13cca89a809"),
    ("train.parquet.part042", 102760448, "4519f362828ad10de0f2cbb8319c4f19b05d9095c0e4233bb3eb471f3121b010"),
    ("train.parquet.part043", 102760448, "7fb7fe63f2d462d466bf2d90f067541bda85be882d70ea08111aba7ba3e7ae1f"),
    ("train.parquet.part044", 102760448, "637046f2d260d330a4af2e6fe1510a63d50a926a445dea1355e550d0fb54d577"),
    ("train.parquet.part045", 102760448, "6bdd4eff2d74277a5364a35621e1cb764d720c7b321ddfe414105fb983df0220"),
    ("train.parquet.part046", 102760448, "ce82eee81a7b6a60da993c746ec4c6186e5ece5fb2e18c42825c5183a49f5cce"),
    ("train.parquet.part047", 102760448, "b06b7c1127cd53196fcfca401c3670d9231469f59c151c810aec15b11830eb33"),
    ("train.parquet.part048", 102760448, "b68b295e597bedfbe0a261b8bf6d09ebfb7c7609950a3a8913c2fa3770a50db1"),
    ("train.parquet.part049", 102760448, "ee5fb2a944f5c019c548ea2a56ebaadb6330669270bd1c480ee90dba51292291"),
    ("train.parquet.part050", 102760448, "8116b090c3e4da97d45f68a9b9be96da4cd2c1f994dbbb4b6cdd1ac51ca13baf"),
    ("train.parquet.part051", 102760448, "b60593d954fd26f1721bc386a9527c61491f10550901042c2301aa0d83ce94fe"),
    ("train.parquet.part052", 102760448, "daa7954521165d3f875f0ba64be49bb0673462217ef7f161f48df967b4064802"),
    ("train.parquet.part053", 102760448, "55ad99291a63a11b11e459e7a7c5bacd434cd3f5fa5040fad22059dc1287a603"),
    ("train.parquet.part054", 102760448, "a264e42d58c21381596379c67cff6ad75a3c3903a9d2e42d7a89b4ad1495c6a0"),
    ("train.parquet.part055", 102760448, "d9e3be2b3503b0e57725f2a6cfc55714ab6423645d0d675db5bb413a153ab97c"),
    ("train.parquet.part056", 102760448, "0b89dc8923f10c351289cbed48faf4a96256ed9ddc4d6835591c0519c22d5653"),
    ("train.parquet.part057", 102760448, "99d721a09ec9805646afe2e08660d4eaf2d694cfd8c66502ee8e47d37bec0416"),
    ("train.parquet.part058", 102760448, "3bf45ded7eb26208de7cf86f6a4f5330f6517a07f03cc289aea4d3a81d34c5fc"),
    ("train.parquet.part059", 102760448, "91dea3e1551ff5d07f6aa43592e918f553c5f725738c636129099286599ef491"),
    ("train.parquet.part060", 102760448, "57f0048f0bf0a00c4d038976eeb41b01abdf17c1edff55c05ff910c566e17e77"),
    ("train.parquet.part061", 102760448, "0d68a3435166acca3e22a61a01068f95d8001aad4def3d8c4ae2bc14fb456028"),
    ("train.parquet.part062", 102760448, "77f067ddfdf1a0a349b93fda06b0ab8d65435588ab4f24d1a1ba01e6db8e2324"),
    ("train.parquet.part063", 102760448, "1b5bdf145f70b3034dce8c3287766fb5f90bd47c6058e47c77d930f348785448"),
    ("train.parquet.part064", 102760448, "bdb5f124c312cd4e9815eb1a311fe95d65808b5e72540ef9733fff6325ac83c3"),
    ("train.parquet.part065", 102760448, "57b55d095bf8f06c90bc4394c2fa753d0273210f0b257fc367debbf53515f905"),
    ("train.parquet.part066", 102760448, "ebdde0086118f9bae60a2a735ddc85f5481d625e7c2335d99e637905442c26ad"),
    ("train.parquet.part067", 102760448, "a22559773844c28964564856ad3b77138b7a478b4aec3eb6f3c06b803887d048"),
    ("train.parquet.part068", 102760448, "780099edf7aba42cade9267681b142c91fa0d5c9aeaca8fd5b87a42d003525a0"),
    ("train.parquet.part069", 102760448, "1347be2fe6370ea1ec6ec89765a7bbeaf149b9a428b68288d16f0874609b90d0"),
    ("train.parquet.part070", 102760448, "6ab62f1758227498939daa583f60fb6ae552008d4c9302f3f962729f4b849913"),
    ("train.parquet.part071", 102760448, "ac6537a493ee5c2d5e0c2fa09a39f346c02412ec2723d1cfe2713578c6a34cdf"),
    ("train.parquet.part072", 102760448, "14c9dfae2dffc9da1664056343612192da573a4e13efd99acc1e362c094e4357"),
    ("train.parquet.part073", 102760448, "ecdfb276d8d8b28a97aa05a95b16048d540cd31aec491fdd30ceee346d951f12"),
    ("train.parquet.part074", 102760448, "62b2fc6bb1976d50c2252de5b765e5ab2296867f73c2e830a3a5d63ec4c1de5a"),
    ("train.parquet.part075", 102760448, "7d5384f5da9dd39e75be946d6888b6bd44e01b9e24fd7752124f94dedc00f2a1"),
    ("train.parquet.part076", 102760448, "2ca6dbd9e0e1482a2f139ca599cc5d6384c3f8f8ad93885febc47b95b8c523d3"),
    ("train.parquet.part077", 102760448, "4255ca36fe8ee216c94e4d84f850a594eb118d45841d57f7f1f95485e1dcde43"),
    ("train.parquet.part078", 102760448, "01fbaf513834665d889be39578a310d0b9f6338e5adba7038559f1782dfae6d4"),
    ("train.parquet.part079", 102760448, "25a70f849c6afd854c938b47cdb1fa04f2096c3fb866d3add84097224942626a"),
    ("train.parquet.part080", 102760448, "43b331b013e67121e18e69d6acc487906a9328b227b17ab56507ff0edb7b83a3"),
    ("train.parquet.part081", 102760448, "e5dfecc14683c5db317af3d0126eafb79401dfcfd2c9a1c1d821ee7221f31336"),
    ("train.parquet.part082", 102760448, "1e43d7303591c9b5b8ca3374ce4bdd3f0b829a1d23115fa62abf840b7e3a4e3b"),
    ("train.parquet.part083", 102760448, "abac3d64866a8ffdc0eff046a89fe1b59c84016e58e2ef7eea4adb177672724e"),
    ("train.parquet.part084", 102760448, "dc48e57d4e5fe6436fe788e3b6585bf8934265a0cec18575aad3f369727a1633"),
    ("train.parquet.part085", 102760448, "40f18ee8c3f470f6f80e61f1521b802bc25a8c386a60dfe04d4b53d2e1e36400"),
    ("train.parquet.part086", 102760448, "d8ea13b8376b5c0f4e3e238092f58cf2f0f7e68f508f3eee95a44bea9653e4a2"),
    ("train.parquet.part087", 102760448, "b70830d0e18e20d8d3eac2bd3ba752ce6d10f808b604b9d26e9461949c8cba15"),
    ("train.parquet.part088", 102760448, "d28408a3c39d9fa396839c141ddf8ec64deb5dcacc975601960cc0709cf5ad4f"),
    ("train.parquet.part089", 102760448, "a7b09b0135407763eb9e85f2bbc58b91677b95cfaddaa429221b4ee2cbb4936e"),
    ("train.parquet.part090", 102760448, "52fe7e5c448788fdf77921066675e93c17419ba5238fbf7f5d9c04e08ec6dc5c"),
    ("train.parquet.part091", 102760448, "df049f59ffe521646bab9e916723ea6e17698f9ccc6ddff5938a99df45384d53"),
    ("train.parquet.part092", 102760448, "44664443852927950f59e1f2f486185de8f20fe32e7aa7630e701818ba5e2e24"),
    ("train.parquet.part093", 102760448, "e09d11dba522389b5365c8be676d913f06ddd2264f4f24a0825e1b654a266871"),
    ("train.parquet.part094", 102760448, "c5764ab9891b205e18db58bf8ef52be523bff1697b61ec1da80edddf42b9fd82"),
    ("train.parquet.part095", 102760448, "e45ae255fd0c5c3ed6e61f0d4f446357706a1c6c0e1327cf88916f20422e8c25"),
    ("train.parquet.part096", 102760448, "1f035158343c9400f333e08a52564949410df0f4b6c71544a5802ab594dffaf6"),
    ("train.parquet.part097", 102760448, "3bff0e4cc1e56b2df0793b57eefc28c16807170835d895bb8d589cb8c007a56b"),
    ("train.parquet.part098", 26817809, "a3fb250a641cb888e9dc7068591aecec4e0a27488a3bff1e116595e45c97e353"),
]


def digest(stream, size):
    h = hashlib.sha256()
    while size:
        buf = stream.read(min(size, 4 * 1024 * 1024))
        if not buf:
            raise IOError("Incomplete file")
        h.update(buf)
        size -= len(buf)
    return h.hexdigest()


def fetch(stream, name, start, size, expected):
    for attempt in range(6):
        try:
            stream.seek(0, os.SEEK_END)
            have = min(size, max(0, stream.tell() - start))
            if have < size:
                headers = {"Range": "bytes=%d-" % have} if have else {}
                req = urllib.request.Request(BASE + name, headers=headers)
                with urllib.request.urlopen(req, timeout=120) as response:
                    if response.status == 200:
                        have = 0
                    elif response.status != 206 or not response.headers.get("Content-Range", "").startswith("bytes %d-" % have):
                        raise IOError("Incorrect range returned")
                    stream.seek(start + have)
                    stream.truncate()
                    left = size - have
                    while left:
                        buf = response.read(min(1024 * 1024, left))
                        if not buf:
                            raise IOError("Incomplete response")
                        stream.write(buf)
                        left -= len(buf)
            stream.seek(start)
            if digest(stream, size) == expected:
                return
            stream.truncate(start)
            raise IOError("SHA-256 mismatch")
        except (OSError, EOFError, http.client.HTTPException) as exc:
            if attempt == 5:
                raise
            print("Retrying", name, type(exc).__name__, file=sys.stderr)
            time.sleep(2 ** attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-o", "--output", type=Path, default=Path(FILE))
    target = parser.parse_args().output
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        with target.open("rb") as f:
            if target.stat().st_size == SIZE and digest(f, SIZE) == SHA:
                print("Already verified:", target)
                return
        sys.exit("Output exists with different contents. Choose another path with -o.")
    temp = target.with_name(target.name + ".partial")
    temp.touch(exist_ok=True)
    if shutil.disk_usage(target.parent).free < SIZE - temp.stat().st_size:
        sys.exit("Insufficient disk space")
    offset = 0
    with temp.open("r+b") as f:
        for index, (name, size, expected) in enumerate(PARTS, 1):
            print("[%d/%d] %s" % (index, len(PARTS), name), flush=True)
            fetch(f, name, offset, size, expected)
            offset += size
        f.truncate(offset)
        f.seek(0)
        if offset != SIZE or digest(f, SIZE) != SHA:
            sys.exit("Final SHA-256 mismatch. Run this command again to repair the download.")
    temp.rename(target)
    print("Verified:", target, SHA)


if __name__ == "__main__":
    main()

