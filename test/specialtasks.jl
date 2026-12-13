
using Tar
@testset "issue 19" begin
    src = mktempdir(); write(joinpath(src, "a.txt"), "hello")
    tarball = Tar.create(src, tempname() * ".tar")
    run(`gzip $tarball`)
    dst = mktempdir()
    tc = run(pipeline(tarball * ".gz", gunzip(), tarx(dst)))
    @test tc isa ChannelBuffers.TaskChain
end

function testreadtar(fn)
    file = dpath("..", fn)
    out = IOBuffer()
    open(pipeline(file, tarxO())) do tl
        return read(tl)
    end
end

@testset "tarxO: read gnu and posix" begin
    osp = testreadtar("testposix.tar")
    osg = testreadtar("testgnu.tar")
    @test osp == osg
    osc = open(pipeline(tarc(dpath()), tarxO())) do tl
        read(tl)
    end
    @test osc == osp
end
