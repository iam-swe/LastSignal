"""LastSignal's optional AAIF integration scenario."""


def cli() -> None:
    try:
        from aaif_integration.openenv_app import main
    except ModuleNotFoundError as exc:
        if exc.name != "openenv":
            raise
        raise SystemExit("Install LastSignal with the aaif extra to run the live episode.") from None
    main()
